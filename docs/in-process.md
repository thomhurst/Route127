---
title: Run inside a .NET process
description: Run Route127.Azure inside a .NET test or application, and control its clock.
---

The package `Route127.Azure` runs the emulator inside a .NET 10 or .NET 11 process, such as a test project. It uses the same broker and protocol code as the container, and clients connect to it over TCP in the same way.

## Package or container

| Use | When |
|---|---|
| The container | For any language, and for most tests. It runs as a separate process with fixed ports, as Microsoft's emulator does. See [Run from source](run-from-source.md#docker-image) |
| The package | For .NET tests that cannot use Docker, that each need a server of their own, or that control time |

## Install

The package is not on nuget.org yet, so create it from [the repository](https://github.com/thomhurst/Route127):

```shell
dotnet pack src/Route127.Azure -c Release -p:Version=0.0.0-local -o <directory>
```

Add that directory as a [package source](https://learn.microsoft.com/en-us/nuget/reference/nuget-config-file#packagesources) of your project. Then add the package, and the official SDK, which it does not bring with it:

```shell
dotnet add package Route127.Azure --version 0.0.0-local
dotnet add package Azure.Messaging.ServiceBus
```

The machine also needs the ASP.NET Core runtime.

## Send and receive

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure;

await using var bus = await Route127Azure.StartAsync(options =>
{
    options.AddQueue("orders", queue => queue.MaxDeliveryCount = 3);
    options.AddTopic("events", topic => topic.AddSubscription("audit"));
});

await using var client = new ServiceBusClient(bus.ConnectionString);
await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"));

var receiver = client.CreateReceiver("orders");
var message = await receiver.ReceiveMessageAsync();
await receiver.CompleteMessageAsync(message);

var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
await admin.CreateQueueAsync("invoices");
```

When `StartAsync` returns, the entities exist and clients can connect. Always use the connection strings of the server, because its ports are different each time. `DisposeAsync` stops the server, and its messages and entities are lost.

## End a lock without waiting

`FakeTimeProvider` is in the package `Microsoft.Extensions.TimeProvider.Testing`. This example takes a message and does not settle it. It then moves the clock to the end of the lock:

```csharp
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure;

var time = new FakeTimeProvider(DateTimeOffset.UtcNow);

await using var bus = await Route127Azure.StartAsync(options =>
{
    options.TimeProvider = time;
    options.AddQueue("orders", queue => queue.LockDuration = TimeSpan.FromMinutes(1));
});

await using var client = new ServiceBusClient(bus.ConnectionString);
await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"));

var receiver = client.CreateReceiver("orders");
await receiver.ReceiveMessageAsync();

// Ends the lock, so the queue delivers the message again.
time.Advance(TimeSpan.FromMinutes(1));
var again = await receiver.ReceiveMessageAsync(); // again.DeliveryCount is 2
```

## The two clocks

| Clock | Controls | Can a test control it? |
|---|---|---|
| Broker time | What happens to messages and entities, such as locks, time-to-live, scheduled messages and duplicate detection | Yes, with `TimeProvider` |
| Connection time | Connections, such as idle time-outs | No. It is always the system clock |

So advancing the clock never drops a connection. The SDK uses the system clock too, so its receive time-outs and retries take real time.

Start your clock at the current time. The [package README](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure/README.md#what-the-clock-cannot-control) explains why, and has the other limits of a controlled clock.

## Differences from the container

| | Package | Container |
|---|---|---|
| Network | Listens only on `127.0.0.1` | Listens on every interface of the container |
| Ports | Free ports, unless you set `AmqpPort` and `HttpPort` | 5672 and 5300 |
| TLS | Not available | Optional, on port 5671 |
| Settings | Only the options in code. It reads none of the variables of the container, such as `EMULATOR_HTTP_PORT` or `ROUTE127_LOG_LEVEL` | [Environment variables](configuration.md) |
| Entities | None, until you add them in code or set `ConfigPath` or `ConfigJson` | From the mounted `Config.json`, or from Microsoft's default file |
| Log | None, unless you set `LoggerFactory`. It ignores `Logging.Type` in `Config.json` | On standard output, and in files when `Config.json` asks for them |
| Memory after a load peak | Left to the garbage collector of your process. Giving it back at once would pause your whole application | Given back to the operating system |

The [package README](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure/README.md) describes the options.
