---
title: Run from source
description: Build and run Route127.Azure from its source code.
---

No image or package has been published yet, so the only way to run Route127.Azure is to build it. For now, clients can send messages to queues and topics, one at a time or in a batch, and peek, receive, complete, abandon and dead-letter them from queues and subscriptions, and renew their locks. They can also use sessions, including session state, and manage queues and topics. Duplicate detection works too.

## Docker image

You need Docker. From the root of [the repository](https://github.com/thomhurst/Route127):

```shell
docker build -f docker/Dockerfile -t route127-azure:local .
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 route127-azure:local
```

Then check that the server is ready:

```shell
curl http://localhost:5300/health
```

Clients connect with this string, where `SAS_KEY_VALUE` is literal text:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

`ServiceBusAdministrationClient` uses the HTTP port, so it needs `Endpoint=sb://localhost:5300;` with the same other parts.

| Port | Use |
|---|---|
| 5672 | AMQP without TLS |
| 5300 | HTTP: the management API and `/health`. Set `EMULATOR_HTTP_PORT` to change it |

To use your own entities, mount a `Config.json` for Microsoft's emulator:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 \
  -v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" route127-azure:local
```

Without one, the image uses Microsoft's default file. The server also reads this path when it runs outside a container.

Set `ROUTE127_LOG_LEVEL` to `Trace`, `Debug`, `Information` (the default), `Warning`, `Error` or `None` to choose what the container logs.

The container runs as a non-root user and needs no writable file system or capabilities, so it also works with `--read-only --cap-drop ALL`.

On x64 the image needs a CPU that supports x86-64-v2, which .NET 11 requires.

## Build and test

You need the .NET SDK version in [`global.json`](https://github.com/thomhurst/Route127/blob/main/global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

[AGENTS.md](https://github.com/thomhurst/Route127/blob/main/AGENTS.md) has the other commands, the requirements and the testing rules.
