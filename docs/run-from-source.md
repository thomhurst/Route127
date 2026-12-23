---
title: Run from source
description: Build and run Route127.Azure from its source code.
---

Build it yourself to change it, or to try something that is not in a release yet. Otherwise use [the published image](intro.md#quick-start).

## Docker image

You need Docker. From the root of [the repository](https://github.com/thomhurst/Route127):

```shell
docker build -f docker/Dockerfile -t route127-azure:local .
```

Then use `route127-azure:local` instead of the name of the published image, in any command or file of these pages. If a Compose file has `pull_policy: always`, remove that line, because Docker cannot pull a local image.

The two .NET packages that start the container take the name in code:

- **Testcontainers:** `new Route127ServiceBusBuilder("route127-azure:local")`
- **Aspire:** `RunAsRoute127(container => container.WithImageRegistry(null).WithImage("route127-azure", "local"))`

## Build and test

You need the .NET SDK version in [`global.json`](https://github.com/thomhurst/Route127/blob/main/global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

[AGENTS.md](https://github.com/thomhurst/Route127/blob/main/AGENTS.md) has the other commands, the requirements and the testing rules.
