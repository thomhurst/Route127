---
title: Testcontainers
description: Start Route127.Azure from tests with Testcontainers, with the Route127.Azure.Testcontainers NuGet package for .NET, or a generic container for Java, Go, Node.js and Python.
---

[Testcontainers](https://testcontainers.com/) starts Route127.Azure in Docker for your tests, and removes it afterwards. It starts one small container. There is no SQL Server, no licence to accept and no Azure subscription.

For .NET, use the package [`Route127.Azure.Testcontainers`](https://www.nuget.org/packages/Route127.Azure.Testcontainers). For other languages, use a [generic container](#other-languages).

To run the emulator inside the test process instead, without Docker, see [Run inside a .NET process](in-process.md).

## .NET

You need Docker. Add the package and the official SDK to your test project:

```shell
dotnet add package Route127.Azure.Testcontainers
dotnet add package Azure.Messaging.ServiceBus
```

Then start a container, and connect to it:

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

When `StartAsync` returns, the server is ready.

### Queues and topics

- **From a file:** `WithConfig` takes a [`Config.json`](configuration.md#configjson) for Microsoft's emulator, as a path or as JSON text. The path is relative to the working directory of the test, so copy the file to the output directory of your project.
- **The default:** without `WithConfig`, the container has the entities of Microsoft's default file, such as `queue.1`.
- **In code:** create them with `ServiceBusAdministrationClient`.

### Options

- **Image:** the default is `ghcr.io/thomhurst/route127-azure` with the version of the package. Pass another one to the constructor, for example `new Route127ServiceBusBuilder("tomhurst/route127-azure:latest")` for the copy on Docker Hub.
- **Settings:** `WithEnvironment` sets any [environment variable of the server](configuration.md#environment-variables). For example, `.WithEnvironment("ROUTE127_LOG_LEVEL", "Debug")` logs more.
- **Ports:** they are free ports of the host, so containers can run at the same time. Always take the connection string from the container.
- **Errors:** when the server refuses its configuration, `StartAsync` throws an exception that contains the log.

## Other languages

Use the generic container of Testcontainers. The settings are the same in each language:

| Setting | Value |
|---|---|
| Image | `ghcr.io/thomhurst/route127-azure:latest` |
| Port for messages | 5672 |
| Port for administration and `/health` | 5300 |
| Ready when | `GET /health` on port 5300 succeeds |
| Your own queues and topics | Copy a `Config.json` to `/ServiceBus_Emulator/ConfigFiles/Config.json` |

Build the connection string from the host and the mapped port. `SAS_KEY_VALUE` is literal text:

```text
Endpoint=sb://<host>:<mapped port>;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

These tests are complete examples. They read the name of the image from a variable:

| Language | Example |
|---|---|
| Java | [`WithoutSqlServerTest.java`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-java/src/test/java/route127/WithoutSqlServerTest.java) |
| Go | [`without_sql_server_test.go`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-go/without_sql_server_test.go) |
| Node.js | [`generic-container.test.js`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-node/generic-container.test.js) |
| Python | [`test_generic_container.py`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-python/test_generic_container.py) |

## If you use the Service Bus module

The Service Bus modules of Testcontainers can start Route127.Azure too, but most of them also start SQL Server. [Switch from Microsoft's emulator](switching.md#testcontainers) shows what to change.
