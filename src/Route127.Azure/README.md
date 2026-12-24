# Route127.Azure

An in-memory emulator of Azure Service Bus that runs inside your .NET process. Each test can have its own server, and control its clock. It needs no Docker and no Azure subscription.

Route127 is at an early stage, and some features of Azure Service Bus are missing. [The project page](https://github.com/thomhurst/Route127) lists what works. It is a tool for development and testing, not a production message broker: all messages and entities are lost when the server stops.

## Set up

You need .NET 10 or .NET 11, with the ASP.NET Core runtime. Add this package and the official SDK, `Azure.Messaging.ServiceBus`, to your test project. This package does not bring the SDK with it, so you choose its version.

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

- **Ready:** when `StartAsync` returns, the entities exist and clients can connect. It throws if an entity is not valid or a port is in use.
- **Ports:** the server listens only on `127.0.0.1`, on free ports. Set `AmqpPort` and `HttpPort` for fixed ones.
- **Config.json:** set `ConfigPath` or `ConfigJson` to use the entities of a `Config.json` for Microsoft's emulator. You can add entities in code too.
- **Several servers:** they can run at the same time in one process, and share nothing.
- **Large messages:** set `Tier` to `Route127Tier.Premium` to allow messages of up to 100 MB, and `MaxMessageSizeInKilobytes` of a queue or topic to accept them. Partitioned entities and non-exclusive sessions are still refused.
- **Log:** set `LoggerFactory` to see what the server does. By default, it logs nothing.
- **Stop:** `DisposeAsync` closes the connections and releases the ports.

## Control the clock

Pass a `TimeProvider`, for example `FakeTimeProvider` from the package `Microsoft.Extensions.TimeProvider.Testing`. A test can then wait for a lock to end without a delay:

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

The clock controls message and session locks, time-to-live, scheduled messages, duplicate detection, the automatic deletion of idle entities and the timestamps of messages. Delivery to the client is still asynchronous, so await the receive after you advance the clock.

### What the clock cannot control

Connections and the SDK use the system clock:

- **Start at the current time.** The SDK compares the times of the server with the system clock. A clock that starts far from it gives wrong results, for example for lock renewal.
- **Time-outs and retries of the client run in real time.** `ReceiveMessageAsync(TimeSpan.FromSeconds(5))` waits 5 real seconds when there is no message.
- **`ServiceBusProcessor` renews locks by the system clock.** When you advance the clock, a lock can end before the processor renews it. Tests that advance the clock are most predictable with `ServiceBusReceiver`.
- **Connections stay open.** Advancing the clock never triggers an idle time-out.

## Supported API

Only the public types of the `Route127.Azure` assembly are supported, and the compiler sees no others. The package also contains internal assemblies, which can change in any version.

## Licence

[MIT](https://github.com/thomhurst/Route127/blob/main/LICENSE). Route127 is an independent project. It is not affiliated with or endorsed by Microsoft.
