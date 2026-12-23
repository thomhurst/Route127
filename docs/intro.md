---
slug: /
title: What is Route127?
description: Lightweight, in-memory service bus emulators for development and testing.
---

Route127 is a family of lightweight, in-memory service bus emulators for development and testing. The first is **Route127.Azure**, which emulates Azure Service Bus.

An application that uses an official Azure Service Bus SDK works against it with a different connection string. It needs neither SQL Server nor an Azure subscription.

> Route127 is new, and its version is below 1.0. [Compatibility](compatibility.md) lists what works, what does not, and the SDK versions that are tested.

## Quick start

Start the server with Docker:

```shell
docker run -d --rm --name route127 -p 5672:5672 -p 5300:5300 ghcr.io/thomhurst/route127-azure:latest
```

It is ready when `http://localhost:5300/health` answers. Connect with this string, where `SAS_KEY_VALUE` is literal text:

```text
Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

[Connect with an SDK](connecting.md) has a complete program for .NET, Java, Python, JavaScript and Go. It uses `queue.1`, which the server has by default. To use your own queues and topics, [mount a `Config.json`](configuration.md#configjson).

`docker stop route127` stops the server. Its messages are lost.

## Where to go next

- [Switch from Microsoft's emulator](switching.md), in `docker run`, Compose, Testcontainers or Aspire.
- [Connect with an SDK](connecting.md), also over WebSockets or TLS, and with the administration client.
- [Run inside a .NET process](in-process.md) to use it in .NET tests without Docker, and control its clock.
- [Troubleshooting](troubleshooting.md) for common errors.
- [Configuration](configuration.md) for `Config.json`, the environment variables, memory, TLS and the log.
- [Compatibility](compatibility.md) for the features and SDK versions that work, and the differences from Azure Service Bus.
- [Metrics](metrics.md) to see what a running server is doing.
- [Run from source](run-from-source.md) and [Architecture](architecture.md), if you want to contribute.

## What you can install

- **Docker image:** `ghcr.io/thomhurst/route127-azure:latest`, with a copy at `docker.io/tomhurst/route127-azure`. It works with any language, and takes the place of Microsoft's emulator, with the same `Config.json`, ports and connection string. `latest` is the newest release. To get the same server each time, use the number of a [release](https://github.com/thomhurst/Route127/releases).
- **`Route127.Azure`:** a NuGet package that runs inside a .NET process, mainly for tests. Tests can control its clock through `TimeProvider`.
- **[`Route127.Azure.Testcontainers`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Testcontainers/README.md) and [`Route127.Azure.Aspire.Hosting`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Aspire.Hosting/README.md):** NuGet packages that start the Docker image from .NET.

## What works

- Queues, topics and subscriptions
- Peek-lock and receive-and-delete, lock renewal, dead-lettering and message time-to-live
- SQL and correlation filters
- Sessions, including session state
- Scheduled messages, deferral, duplicate detection and auto-forwarding
- Transactions, including across entities
- The management API used by `ServiceBusAdministrationClient`
- AMQP over WebSockets, and optional TLS

The main compatibility target is the .NET SDK, `Azure.Messaging.ServiceBus`. The Java, Python, JavaScript and Go SDKs are [tested too](compatibility.md#tested-sdk-versions).

## What it is not for

Route127 is not a production message broker. All state is in memory and is lost when it stops.

It also gives no protection. It accepts every shared access key and token, and checks no rights. The management API also answers web pages of any origin. Do not make its ports available to a network that you do not trust.
