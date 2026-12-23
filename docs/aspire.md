---
title: Aspire
description: Run the Azure Service Bus resource of an Aspire AppHost on Route127.Azure, with the Route127.Azure.Aspire.Hosting NuGet package and RunAsRoute127.
---

The package [`Route127.Azure.Aspire.Hosting`](https://www.nuget.org/packages/Route127.Azure.Aspire.Hosting) runs the Azure Service Bus resource of an [Aspire](https://aspire.dev/) AppHost on Route127.Azure. It starts one small container. Aspire's own `RunAsEmulator` also starts SQL Server, which Route127.Azure does not need.

## Use

You need Docker. Add the package to your AppHost:

```shell
dotnet add package Route127.Azure.Aspire.Hosting
```

Then call `RunAsRoute127` instead of `RunAsEmulator`:

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();

messaging.AddServiceBusQueue("orders").WithProperties(queue => queue.MaxDeliveryCount = 5);
messaging.AddServiceBusTopic("events").AddServiceBusSubscription("audit");

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(messaging)
    .WaitFor(messaging);

builder.Build().Run();
```

`AddDotnetProject` is in the package `Aspire.Hosting.Dotnet`. The rest is the normal Aspire integration, so the worker uses `Aspire.Azure.Messaging.ServiceBus` without extra settings:

```csharp
builder.AddAzureServiceBusClient("messaging");
```

When you publish the application, `RunAsRoute127` has no effect, and the same model describes the namespace in Azure.

## Options

```csharp
builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container
    .WithConfigurationFile("Config.json")
    .WithEnvironment("ROUTE127_LOG_LEVEL", "Debug"));
```

- **Entities from a file:** `WithConfigurationFile` uses a [`Config.json`](configuration.md#configjson) for Microsoft's emulator. Declare the entities either in the file or in code. With both, the application does not start.
- **Settings:** `WithEnvironment` sets any [environment variable of the server](configuration.md#environment-variables).
- **Image:** the default is `ghcr.io/thomhurst/route127-azure` with the version of the package. Change it with `WithImageRegistry`, `WithImage` and `WithImageTag`.

### SQL filters

Aspire has no property for a SQL expression. `WithConfiguration` changes the generated `Config.json`, so it can add one to a rule with `FilterType = AzureServiceBusFilterType.SqlFilter`:

```csharp
using System.Text.Json.Nodes;

container.WithConfiguration(document =>
    document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![0]!["Rules"]![0]!["Properties"]!["SqlFilter"] =
        new JsonObject { ["SqlExpression"] = "priority > 5" });
```

The callback runs when the application starts, and again when the container is created. Each time it gets a new document.

### Names

Service Bus allows at most 260 characters in the name of a queue or topic, and 50 in that of a subscription or rule. When a name in code is too long or has a character that is not allowed, the application does not start, and the error says which resource has it.

If you set the names for Azure in `ConfigureInfrastructure`, the names in the model are only for local runs. `RunAsRoute127` does not see that change, so shorten a long name with `WithConfiguration`. The check runs after it.

### Administration

The connection string that `WithReference` passes is for messages. For `ServiceBusAdministrationClient`, pass another one to the project:

```csharp
.WithEnvironment("ConnectionStrings__administration", messaging.GetAdministrationConnectionString())
```

## If you keep RunAsEmulator

It works with Route127.Azure when you change the image and its registry, but it still starts SQL Server. [Switch from Microsoft's emulator](switching.md#aspire) shows how.
