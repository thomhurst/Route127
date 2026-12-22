<p align="center">
  <img src="docs/images/route127.svg" alt="Route127: a red number 127 bus carrying envelopes, with more envelopes queueing at the bus stop" width="100%">
</p>

# Route127

[![CI](https://github.com/thomhurst/Route127/actions/workflows/ci.yml/badge.svg)](https://github.com/thomhurst/Route127/actions/workflows/ci.yml)
[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE)

Lightweight, in-memory service bus emulators for development and testing.

The first is **Route127.Azure**, which emulates Azure Service Bus. The aim is for an application using an official Azure Service Bus SDK to work against it by changing only the connection string.

> [!IMPORTANT]
> **Route127 is not usable yet.** The solution, build and CI are in place, but the emulator does not send or receive messages, and no Docker image or NuGet package has been published. Follow [the tracking issue](https://github.com/thomhurst/Route127/issues/1) for progress.

## What it will do

Route127.Azure is planned in two forms, both using the same broker and protocol code:

- **Docker image:** works with any language. It is designed as a drop-in replacement for Microsoft's Service Bus emulator, with the same `Config.json`, ports and connection string.
- **NuGet package:** runs inside a .NET application's own process, mainly for tests. Tests can control its clock through `TimeProvider`.

It is being built to start quickly, use little memory and deliver messages fast. The server is compiled with Native AOT and needs neither SQL Server nor an Azure subscription.

### Planned for the first release

- Queues, topics and subscriptions
- Peek-lock and receive-and-delete, lock renewal, dead-lettering and message time-to-live
- SQL and correlation filters
- Sessions, including session state
- Scheduled messages, deferral, duplicate detection and auto-forwarding
- Transactions, including across entities
- The management API used by `ServiceBusAdministrationClient`
- AMQP over WebSockets

The main compatibility target is the .NET SDK, `Azure.Messaging.ServiceBus`. The Java SDK will also be tested, and Python, JavaScript and Go are planned.

### What it is not for

Route127 is not a production message broker. All state is in memory and is lost when it stops.

## Building from source

You need the .NET SDK version in [`global.json`](global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

## Contributing

Work is split into [GitHub issues](https://github.com/thomhurst/Route127/issues), each with its own specification. Start with [the tracking issue](https://github.com/thomhurst/Route127/issues/1), which lists them in order, and read [AGENTS.md](AGENTS.md) for the requirements, technical decisions and testing rules.

Behaviour that could not be confirmed against Azure Service Bus is recorded in [docs/compatibility.md](docs/compatibility.md).

## Licence

[MIT](LICENSE)

Route127 is an independent project. It is not affiliated with or endorsed by Microsoft.
