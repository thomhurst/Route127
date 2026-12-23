# Route127: agent guide

Route127 is a family of lightweight, in-memory service bus emulators. The first is **Route127.Azure**, which emulates Azure Service Bus.

This file holds the project's requirements and working rules. Read it before starting an issue. If an issue conflicts with it, raise the conflict on the issue instead of picking one silently.

**Status:** early development. The messaging features in [Scope of the first release](#scope-of-the-first-release) work, and the management API works in part. [docs/compatibility.md](docs/compatibility.md) lists what works, what does not, and what happens when a client uses something that is not supported. The work is scoped into GitHub issues, which hold the detailed protocol and behaviour specifications. Start with the tracking issue, #1.

## Goal

Route127.Azure behaves as if it were a real Azure Service Bus. An application using an official Azure Service Bus SDK should work against it with no code changes, only a different connection string.

It is consumed in these ways:

- **Docker container:** the main product, usable from any language.
- **NuGet package:** runs inside a .NET application's own process, mainly for tests. It uses the same broker and protocol code.
- **Packages that start the container:** `Route127.Azure.Testcontainers` and `Route127.Azure.Aspire.Hosting`, for .NET tests and Aspire AppHosts. They start no SQL Server.

## Requirements

### Compatibility

- **.NET SDK:** full compatibility with `Azure.Messaging.ServiceBus`. This is the primary target.
- **Other SDKs:** also test against the Java SDK, for confidence that we implement the protocol and not one client's habits. Python, JavaScript and Go are desirable.
- **Microsoft's emulator:** Route127.Azure is a drop-in replacement. It accepts the same `Config.json`, ports and `UseDevelopmentEmulator=true` connection string, so users only swap the image name. Route127-only options are separate additions and must not break an existing `Config.json`.
- **Source of truth:** aim for the behaviour of Azure Service Bus itself, established from the SDK source, the SDK repositories' tests and recorded service traffic, and Microsoft's documentation. Where these are silent or conflict, choose the most likely behaviour and record it as unconfirmed.
- **No Azure subscription:** nothing in this project needs one. Do not add tests, CI jobs or tools that connect to real Azure.

### Performance

Performance is a feature, not a later clean-up:

- Route and deliver messages as quickly as possible.
- Start quickly.
- Keep memory use low.

The budgets, and the goals that are not met yet, are in [docs/performance.md](docs/performance.md#budgets). Do not claim a performance improvement without a before-and-after measurement.

### Scope of the first release

- Queues, topics and subscriptions
- Peek-lock and receive-and-delete, lock renewal, dead-lettering and message TTL
- SQL and correlation filters
- Sessions, including session locks and session state
- Scheduled messages, deferral, duplicate detection and auto-forwarding
- Transactions, including cross-entity transactions
- The HTTP management API used by `ServiceBusAdministrationClient`
- AMQP over WebSockets
- The in-process NuGet package, with a `TimeProvider` that tests can control

### Out of scope

- Persistence. State is in memory and is lost when the container stops.
- Production use as a message broker. This is a tool for development and testing.

## Technical decisions

| Area | Decision |
|---|---|
| Runtime | Libraries target .NET 10 and .NET 11. The container executable is .NET 11 with Native AOT |
| Distribution | Docker image and NuGet packages, with the same version. The image is on `ghcr.io/thomhurst/route127-azure`, with a copy on `docker.io/tomhurst/route127-azure`. [docs/releasing.md](docs/releasing.md) explains how to release it |
| Projects | `Route127.Azure` is the library that can be embedded. `Route127.Azure.Server` is the thin executable in the container. `Route127.Azure.Testcontainers` and `Route127.Azure.Aspire.Hosting` start the image. The server never refers to them, and `.dockerignore` keeps them out of its build |
| AMQP 1.0 | Our own purpose-built codec and connection, session and link engine, on `System.IO.Pipelines` |
| Test framework | TUnit |
| Authentication | Accept any SAS key by default |
| Licence | MIT |

Do not add an AMQP library such as `Microsoft.Azure.Amqp` or AMQPNetLite to the server. The official SDKs, and the AMQP libraries they bring with them, are fine in test projects.

## Build and test

These commands need the .NET SDK from `global.json` and the .NET 10 runtimes. Run them from the repository root.

| Task | Command |
|---|---|
| Build | `dotnet build Route127.slnx -c Release` |
| Run all tests | `dotnet test --solution Route127.slnx -c Release` |
| Run one test project | `dotnet test --project tests/Route127.Amqp.Tests -c Release` |
| Publish the server with Native AOT | `dotnet publish src/Route127.Azure.Server -c Release -r linux-x64` |
| Publish a test project with Native AOT | `dotnet publish tests/Route127.Amqp.Tests -c Release -f net11.0 -r linux-x64 -p:PublishAot=true -p:TrimmerSingleWarn=false` |
| Pack the NuGet packages, and test them in separate projects | `tests/Route127.Azure.PackageConsumer/test.sh` |
| Build the Docker image | `docker build -f docker/Dockerfile -t route127-azure:local .` |
| Test the Docker image | `docker/test.sh` |
| Test the release tooling | `docker/test-publish.sh`, and `python3 -B -m unittest discover -s scripts/workflows -p 'Release*Tests.py'` |
| Check that `THIRD-PARTY-NOTICES.md` lists every adapted file | `python3 -B scripts/workflows/ThirdPartyNotices.py` |
| Check the allocations of the micro benchmarks | `dotnet run --project bench/Micro -c Release -- allocations` |
| Measure the Docker image | `dotnet run --project bench/Footprint -c Release -- measure --image route127-azure:local --output results/footprint.json` |
| Check the sizes and the idle memory of that result | `dotnet run --project bench/Footprint -c Release -- check --result results/footprint.json` |
| Compare results with the speed, start and memory budgets, which are for GitHub-hosted runners | `dotnet run --project bench/Load -c Release -- check results/footprint.json results/budgets`, as [bench/README.md](bench/README.md#budgets) explains |
| Run the conformance tests, after building the image | `dotnet run --project tests/Route127.Azure.Conformance -c Release` |
| Run the same tests against the in-process server, without Docker | `dotnet run --project tests/Route127.Azure.Conformance.InProcess -c Release -f net11.0`, and again with `-f net10.0` |
| Run the Java smoke test, after building the image | `tests/interop/java/smoke/run.sh` |
| Check Testcontainers, Aspire and Compose with the image, after building it | `tests/integrations/run.sh <tool>`, as [tests/integrations/README.md](tests/integrations/README.md) explains |
| Check the links between the Markdown files, also part of the run of all tests | `dotnet test --project tests/Route127.Documentation.Checks -c Release` |
| Build the documentation site, with Node.js 24 | `npm --prefix website ci`, then `npm --prefix website run build` |
| Run the Java SDK suite, which takes about 20 minutes | `tests/interop/java/route127.sh`, as [tests/interop/java/README.md](tests/interop/java/README.md) explains |
| Test the Java suite's tooling, after building its image | `tests/interop/java/test.sh` |
| Run the interop scenarios of the other SDKs | `tests/interop/route127.sh`, as [tests/interop/README.md](tests/interop/README.md) explains |
| Run the programs of `docs/connecting.md`, after building the image | `tests/interop/connecting/run.sh` |
| Check the examples of `README.md`, `docs/intro.md`, `docs/run-from-source.md` and `docs/switching.md`, and run the quick start, after building the image | `python3 -B tests/documentation/examples.py run`, as [tests/documentation/README.md](tests/documentation/README.md) explains |
| Test TLS with the SDKs, after building the image | `tests/interop/tls/run.sh` |
| Show which `az servicebus` commands work, after building the image | `tests/interop/azure-cli/run.sh` |
| Test the interop tooling | `tests/interop/test.sh`, then `tests/interop/test.sh python`, `tests/interop/test.sh js` and `tests/interop/test.sh go` |

- The conformance tests need Docker, so they are not in `Route127.slnx`. The in-process run is not in it either, because CI runs it in jobs of its own. `conformance-nightly.yml` runs the one test that waits four minutes. [tests/README.md](tests/README.md) explains how to write one, and what a feature needs to be done.
- The benchmark and measurement tools are in `bench/`. [bench/README.md](bench/README.md) has a command for each.
- CI compares the speed of a ready pull request that changes the server with its base. Add the label `performance` to compare another pull request, or `performance-skip`, with a reason in the description, to skip the comparison. [bench/README.md](bench/README.md#pull-requests) explains both.
- Native AOT cannot cross-compile between operating systems. Replace `linux-x64` with the identifier of your own system, for example `osx-arm64`.
- Warnings are errors, including trimming and AOT warnings.
- The `aot` job in `build-test.yml` also publishes and runs test projects with Native AOT. After changing one of those, publish it locally too, because a normal build does not report every trimming warning. TUnit's `IsEquivalentTo` is one cause.
- The build fails when the public API of a package changes without its `PublicAPI.Unshipped.txt`. Update that file with the change.
- Package versions live only in `Directory.Packages.props`.
- Renovate proposes dependency updates, with the rules in `renovate.json`. When you hold a version on purpose, add a rule there, and say in a comment beside the version when to change it by hand.
- After changing a package version by hand, run `dotnet restore tests/integrations/testcontainers-dotnet --force-evaluate` and commit the changed `packages.lock.json`. CI restores that project in locked mode, and fails with `NU1004` when the file is out of date. Renovate updates the file itself.
- Shared settings live in the `Directory.Build.props` files in the root, `src/` and `tests/`. Do not repeat them in project files.
- `website/` is the Docusaurus site. Its pages are the Markdown files in `docs/`, so do not copy them into `website/`. Add a new page to `website/sidebars.js`.
- Record behaviour that you could not confirm in `docs/compatibility.md`, and the source of adapted tests in `THIRD-PARTY-NOTICES.md`.

## Code guidance

- **Architecture:** [docs/architecture.md](docs/architecture.md) has the rules for threads, lock order, clocks and buffer ownership. Read it before changing the engine, the broker or a contract between them.
- **Native AOT:** server code must publish with no trimming or AOT warnings. Fix the cause instead of suppressing the warning. Avoid runtime code generation and unbounded reflection, and use source generators for work such as JSON serialization.
- **Hot paths:** on the send, route, deliver and settle paths, avoid unnecessary allocations, copies, blocking and lock contention.
- **Dependencies:** each server dependency costs startup time, memory and image size. Justify new ones in the pull request.
- **Time:** use `TimeProvider` for locks, TTL, scheduling and similar behaviour, so tests can control the clock. Keep broker time separate from connection time (idle timeouts, heartbeats and receive waits), so that advancing the broker clock never drops a connection.
- **Embedding:** libraries keep no mutable static state, support several brokers in one process and ports assigned by the operating system, and never touch the host application's console, environment variables, signals or logging. Those belong in the executable.
- **Bounds:** anything that grows with client input needs a limit. Low memory use has to hold under load, not only when idle.
- **Unsupported operations:** return a clear protocol error. Never accept an operation and silently ignore it.

## Testing

- Write .NET tests with TUnit. Do not add xUnit, NUnit or MSTest.
- Every behaviour change needs a test. Test client-visible behaviour through a real SDK where practical, and the codec and broker logic with focused unit tests.
- Conformance tests use the official SDKs against the Route127 container and the in-process package. Base their expectations on existing SDK tests or documentation, and cite the source.
- Look for existing tests to adapt before writing new ones, starting with the Azure SDK repositories. Check the source licence, keep the required notices, and note the original file in the adapted test.
- Do not weaken, skip or delete a failing conformance test to get a passing build. If the test itself is wrong, fix it and cite the evidence.
- Design every test so that it cannot be flaky, as [Reliable tests](#reliable-tests) describes.

### Reliable tests

The result of a test must depend only on the code, not on the speed or load of the machine. Assume that any thread can pause for seconds at any point, that every core is busy, and that other tests, containers and applications run at the same time.

- **Waiting:** wait on a condition or a controlled clock, not a fixed sleep. A real-time limit may only stop a test that hangs, so make it generous. A passing test never comes near it.
- **Time limits under test:** use a fake clock, and move it towards a limit only after the work that must come first has finished. A short real limit, such as 200 ms, fails when the machine pauses.
- **Speed:** do not assert real elapsed time or throughput. To catch slow code, measure processor time or allocations, or count operations.
- **Amounts of work:** do not assume how much happens before a moment, such as the number of retries or disconnects. Continue until enough has happened, then assert.
- **Order:** do not rely on the order in which threads or tasks run. Control it with a signal.
- **Shared resources:** let the operating system choose ports, and keep a port open for as long as the test needs it. Use unique names and directories. Do not assert on state that other tests can change.
- **Network:** a test must not need an external service while it runs. Pin and cache what a build downloads.
- **Fixing a flaky test:** find the cause and remove the dependency. Do not add a retry, a longer limit or a looser assertion instead. Run the test repeatedly while every core is busy, and report that in the pull request.

## Working on issues

- Work on one issue per branch and pull request, except for [documentation and comment changes](#documentation-and-comment-changes). Keep to the issue's scope, and handle anything else you find as [Continuous self-improvement](#continuous-self-improvement) describes.
- Check that the issues it depends on are finished before starting.
- Do not guess protocol details. Confirm them from the AMQP 1.0 specification, SDK source or Microsoft's documentation, and cite the source in the pull request.
- Say what you tested and what you did not. Report failures plainly.
- If a requirement is unclear, ask on the issue before building on an assumption.
- Update this file when a decision here changes.

## Documentation and comment changes

Changes that only edit documentation (including this file and the agent skills), code comments, or both can go straight to `main`, with no pull request, review or CI run.

- Read the full diff first. Every changed line must be documentation text or a comment. If anything else changed, use a pull request for the whole change.
- These do not qualify: comments that tools act on (such as `#pragma` or `// ReSharper disable`), workflow files, configuration and dependencies.
- Programs in `docs/connecting.md` do not qualify either. They must match the tested code in `tests/interop/connecting`, which only CI on a pull request runs.
- C# examples in `docs/in-process.md` and `src/Route127.Azure/README.md` do not qualify either. They must match the tested code in `tests/Route127.Azure.PackageConsumer/Examples`, which only CI on a pull request checks. The same applies to `docs/aspire.md`, `docs/testcontainers.md`, `src/Route127.Azure.Testcontainers/README.md` and `src/Route127.Azure.Aspire.Hosting/README.md`, with the compiled code in `tests/Route127.Azure.ContainerPackageConsumer/Examples`.
- Code blocks in the pages that `tests/documentation` checks do not qualify either, and neither does the name of the image. Run `python3 -B tests/documentation/examples.py check` after editing the text of those pages.
- Compile the project after editing XML documentation comments, because warnings are errors.
- Run `Route127.Azure.Server.Tests` and `Route127.Azure.Tests` after editing `docs/configuration.md`, because they compare it with the source and load its example.
- Build the documentation site after editing `docs/`, because a broken link stops it from being published. In `docs/`, link to files outside that folder with full GitHub URLs.
- Check the links before you push a change to a Markdown file, with the command in [Build and test](#build-and-test). No CI runs then, and a broken link fails the next pull request.
- Rebase on the latest `origin/main`, then push. Never force-push `main`. GitHub reports that the push bypassed the required `CI Passed` check, which is expected here.
- An open pull request that qualifies does not need to wait for a missing review. Under its lock, address any findings, merge its head into an up-to-date `main` with `git merge --no-ff`, and push. GitHub then marks it as merged. This is the only exception to merging with `scripts/Enable-AutoMerge.ps1` or `scripts/Merge-Pr.ps1`.

## Continuous self-improvement

Treat every problem you notice as work to act on, whether you find it while testing, developing, reading code or reviewing. Examples are bugs, flaky tests, incorrect docs, misleading comments, broken tooling, and gaps in these instructions.

- **Trivial and low-risk:** fix it as part of the current work and mention it in the pull request description. If it is only documentation or comments, you can push it straight to `main` instead.
- **Anything larger:** open an issue when you discover it. Say what you saw, where (file and line, command or CI run), how to reproduce it, and what you expected. Search existing issues first, and add to a matching one instead of opening a duplicate.
- **Instructions:** when guidance here or in a skill is wrong, missing or unclear, or a mistake is likely to be repeated, update the guidance so the next agent does not hit it. Keep it short, and correct or remove outdated rules instead of adding exceptions. Requirements and technical decisions are the maintainer's: propose changes to those in an issue.
- Do not ignore a problem because it existed before your change or is unrelated to it.

## Agent loop and pull request reviews

- The [issue-pr-loop skill](.claude/skills/issue-pr-loop/SKILL.md) works the issue and pull request queue. Its [repository guidance](.claude/skills/issue-pr-loop/references/repository.md) holds the review, merge, worktree and output-location rules for this repository. `SKILL.md` is shared with other repositories, so put Route127 rules in the repository guidance.
- Open agent-created pull requests as drafts. Claude Code Review reviews every push, drafts included, and posts a comment that ends in a `CLEAR` or `BLOCKING` verdict for that commit. CI runs only on ready pull requests, so run the tests locally before you push.
- Reply to every review finding with a fix or a reason. When the reviewers have approved the current commit, mark the PR ready and arm auto-merge with `scripts/Enable-AutoMerge.ps1`. GitHub merges it when the required `CI Passed` check passes. Never call `gh pr merge` directly: GitHub does not check the reviews, and an administrator can bypass the required check.
- `scripts/` holds this tooling, not product code. Test it with the `scripts/Test-*.ps1` scripts, which need PowerShell 7, and Docker for the lock tests.

## Security

- This repository is public. Never commit credentials, real connection strings, or personal information.
