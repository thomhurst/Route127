# Route127.Azure.Testcontainers

A [Testcontainers](https://dotnet.testcontainers.org/) module for Route127.Azure, an in-memory emulator of Azure Service Bus. It starts one small container. There is no SQL Server, no licence to accept and no Azure subscription.

Route127 is at an early stage, and some features of Azure Service Bus are missing. [The project page](https://github.com/thomhurst/Route127) lists what works. It is a tool for development and testing, not a production message broker.

## Use

You need Docker. Add this package and the official SDK, `Azure.Messaging.ServiceBus`, to your test project.

```csharp
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Testcontainers;

await using var serviceBus = new Route127ServiceBusBuilder()
    .WithConfig("Config.json")
    .Build();
await serviceBus.StartAsync();

await using var client = new ServiceBusClient(serviceBus.GetConnectionString());
var admin = new ServiceBusAdministrationClient(serviceBus.GetAdministrationConnectionString());
```

- **Entities:** `WithConfig` takes a `Config.json` for Microsoft's emulator, as a path or as JSON text. Without it, the container has the entities of Microsoft's default file, such as `queue.1`. You can also create entities with the administration client.
- **Image:** the default is `ghcr.io/thomhurst/route127-azure` with the version of this package. Pass another one to the constructor: `new Route127ServiceBusBuilder("example.com/route127-azure:1.0.0")`.
- **Log:** `.WithEnvironment("ROUTE127_LOG_LEVEL", "Debug")` logs more. When the server refuses its configuration, `StartAsync` throws an exception that contains the log.
- **Ports:** they are free ports of the host, so containers can run at the same time.

To run the emulator inside the test process, without Docker, use the package `Route127.Azure`.

## Licence

[MIT](https://github.com/thomhurst/Route127/blob/main/LICENSE). Route127 is an independent project. It is not affiliated with or endorsed by Microsoft.
