# Route127.Azure.Aspire.Hosting

Runs the Azure Service Bus resource of an [Aspire](https://aspire.dev/) AppHost on Route127.Azure, an in-memory emulator. It starts one small container. Aspire's own `RunAsEmulator` also starts SQL Server, which Route127.Azure does not need.

Route127 is at an early stage, and some features of Azure Service Bus are missing. [The project page](https://github.com/thomhurst/Route127) lists what works. It is a tool for development and testing, not a production message broker.

## Use

Add this package to your AppHost, and call `RunAsRoute127` instead of `RunAsEmulator`:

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

`AddDotnetProject` is in the package `Aspire.Hosting.Dotnet`. The rest is the normal Aspire integration, so the worker uses `Aspire.Azure.Messaging.ServiceBus` without extra settings. When you publish the application, `RunAsRoute127` has no effect, and the same model describes the namespace in Azure.

## Options

```csharp
builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container
    .WithConfigurationFile("Config.json")
    .WithEnvironment("ROUTE127_LOG_LEVEL", "Debug"));
```

- **Entities from a file:** `WithConfigurationFile` uses a `Config.json` for Microsoft's emulator. Declare the entities either in the file or in code. With both, the application does not start.
- **SQL filters:** Aspire has no property for a SQL expression. `WithConfiguration` changes the generated file, so it can add one to a rule with `FilterType = AzureServiceBusFilterType.SqlFilter`:

  ```csharp
  using System.Text.Json.Nodes;

  container.WithConfiguration(document =>
      document["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![0]!["Rules"]![0]!["Properties"]!["SqlFilter"] =
          new JsonObject { ["SqlExpression"] = "priority > 5" });
  ```

- **Names:** the application does not start when a name in code is one that Service Bus does not allow, such as a rule with more than 50 characters. The error says which resource has it. `WithConfiguration` can shorten a name for local runs.
- **Administration:** `ServiceBusAdministrationClient` needs another port than messages. Pass its connection string with `.WithEnvironment("ConnectionStrings__administration", messaging.GetAdministrationConnectionString())`.
- **Image:** the default is `ghcr.io/thomhurst/route127-azure` with the version of this package. Change it with `WithImageRegistry`, `WithImage` and `WithImageTag`.

## Licence

[MIT](https://github.com/thomhurst/Route127/blob/main/LICENSE). Route127 is an independent project. It is not affiliated with or endorsed by Microsoft.
