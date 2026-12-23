---
slug: /
title: What is Route127?
description: Lightweight, in-memory service bus emulators for development and testing.
---

Route127 is a family of lightweight, in-memory service bus emulators for development and testing. The first is **Route127.Azure**, which emulates Azure Service Bus.

The aim is for an application using an official Azure Service Bus SDK to work against it by changing only the connection string.

> **Route127 is at an early stage.** Clients can send messages to queues and topics, one at a time or in a batch, over TCP or WebSockets, schedule and cancel them, and peek, receive, complete, abandon and dead-letter them from queues and subscriptions, and renew their locks. Sessions work, including session state, and so do transactions, including across entities. Clients can manage the rules of a subscription over the messaging connection, for example with `ServiceBusRuleManager`. `ServiceBusAdministrationClient` can manage queues, topics, subscriptions and rules, and read their counts. Duplicate detection, message time-to-live, auto-forwarding and the automatic deletion of idle entities work too. The other features below do not work yet, and no Docker image or NuGet package has been published. Follow [the tracking issue](https://github.com/thomhurst/Route127/issues/1) for progress.

## What it will do

Route127.Azure is planned in two forms, both using the same broker and protocol code:

- **Docker image:** works with any language. It is designed as a drop-in replacement for Microsoft's Service Bus emulator, with the same `Config.json`, ports and connection string.
- **NuGet package:** runs inside a .NET application's own process, mainly for tests. Tests can control its clock through `TimeProvider`.

Two more NuGet packages start the Docker image from .NET: `Route127.Azure.Testcontainers` for tests, and `Route127.Azure.Aspire.Hosting` for Aspire.

### Planned for the first release

- Queues, topics and subscriptions
- Peek-lock and receive-and-delete, lock renewal, dead-lettering and message time-to-live
- SQL and correlation filters
- Sessions, including session state
- Scheduled messages, deferral, duplicate detection and auto-forwarding
- Transactions, including across entities
- The management API used by `ServiceBusAdministrationClient`
- AMQP over WebSockets

The main compatibility target is the .NET SDK, `Azure.Messaging.ServiceBus`. The Python, JavaScript and Go SDKs are tested with a [shared list of scenarios](https://github.com/thomhurst/Route127/blob/main/tests/interop/scenarios.md). The Java SDK is tested with a [smoke test](https://github.com/thomhurst/Route127/blob/main/tests/interop/java/README.md#smoke-test) on every pull request, and with [Microsoft's own tests](https://github.com/thomhurst/Route127/blob/main/tests/interop/java/README.md) every night.

## What it is not for

Route127 is not a production message broker. All state is in memory and is lost when it stops.

## Where to go next

- [Run from source](run-from-source.md) to build the server and its Docker image.
- [Connect with an SDK](connecting.md) for the connection string, and a program for .NET, Java, Python, JavaScript and Go.
- [Run inside a .NET process](in-process.md) to use it in .NET tests without Docker, and control its clock.
- [Configuration](configuration.md) for `Config.json`, the environment variables, memory, TLS and the log.
- [Metrics](metrics.md) to see what a running server is doing.
- [Compatibility](compatibility.md) for the features and SDK versions that work, and the differences from Azure Service Bus.
- [Architecture](architecture.md) for how the parts work together, if you want to contribute.
