---
title: Switch from Microsoft's emulator
description: Replace Microsoft's Service Bus emulator with Route127.Azure in docker run, Compose, Testcontainers and Aspire.
---

Change the name of the image to `ghcr.io/thomhurst/route127-azure:latest`. Your `Config.json`, ports, environment variables and connection string stay the same.

Route127.Azure never connects to SQL Server, so you can also remove that container and its settings. Some tools start it anyway:

| Tool | Starts SQL Server | Without SQL Server |
|---|---|---|
| `docker run`, Compose | Only if you do | [Remove it](#docker-compose) |
| Testcontainers for .NET and Go, the Service Bus module | Always | [Our package](#net) for .NET, or a generic container |
| Testcontainers for Java, the Service Bus module | You must give it a SQL Server container | [A generic container](#java) |
| Testcontainers for Node.js, the Service Bus module | You must give it a container, but any will do | [A generic container](#go-nodejs-and-python) |
| Aspire, `RunAsEmulator` | Always | [Our package](#aspire) |

In the examples, `-` marks a line of the setup for Microsoft's emulator, and `+` a line for Route127.Azure. The new lines come from files that our tests use.

## Docker run

```diff
 docker run -d --rm --name route127 -p 5672:5672 -p 5300:5300 \
   -v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" \
-  --network my-network -e SQL_SERVER=my-sql-server -e MSSQL_SA_PASSWORD="$PASSWORD" -e ACCEPT_EULA=Y \
-  mcr.microsoft.com/azure-messaging/servicebus-emulator:latest
+  ghcr.io/thomhurst/route127-azure:latest
```

Without the line with `-v`, the server has the same default entities as Microsoft's emulator, such as `queue.1`.

## Docker Compose

```diff title="compose/without-sql-server.yml"
 services:
   emulator:
-    image: mcr.microsoft.com/azure-messaging/servicebus-emulator:latest
+    image: ghcr.io/thomhurst/route127-azure:latest
     volumes:
       # Leave this out to get the default entities: queue.1, and topic.1 with subscription.1 to subscription.4.
-      - "${CONFIG_PATH:-./Config.json}:/ServiceBus_Emulator/ConfigFiles/Config.json"
+      - "${CONFIG_PATH:-./Config.json}:/ServiceBus_Emulator/ConfigFiles/Config.json:ro"
     ports:
       - "5672:5672"
       - "5300:5300"
-    environment:
-      SQL_SERVER: sqledge
-      MSSQL_SA_PASSWORD: "${SQL_PASSWORD}"
-      ACCEPT_EULA: "${ACCEPT_EULA}"
-    depends_on:
-      - sqledge
-  sqledge:
-    image: mcr.microsoft.com/azure-sql-edge:latest
-    environment:
-      MSSQL_SA_PASSWORD: "${SQL_PASSWORD}"
-      ACCEPT_EULA: "${ACCEPT_EULA}"
```

The image has a health check, so another service can wait for it with `depends_on` and `condition: service_healthy`.

### Without editing the file

To keep [Microsoft's template](https://github.com/Azure/azure-service-bus-emulator-installer/tree/c2791685c540ac74a06416fa1280db2872f6ba17/Docker-Compose-Template) as it is, put this in `route127.yml`:

```yaml title="compose/route127.yml"
services:
  emulator:
    image: ghcr.io/thomhurst/route127-azure:latest
    # The templates always pull. This also works with an image that you built yourself.
    pull_policy: missing
```

Then run `docker compose -f docker-compose-default.yml -f route127.yml up --no-deps emulator`. `--no-deps` leaves out SQL Server.

## Testcontainers

### .NET

Use the package [`Route127.Azure.Testcontainers`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Testcontainers/README.md). It starts only Route127.Azure.

To keep the package `Testcontainers.ServiceBus`, change only the image. It still starts SQL Server, and accepts its licence:

```diff title="testcontainers-dotnet/ServiceBusModuleTests.cs"
-await using var container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest")
+await using var container = new ServiceBusBuilder("ghcr.io/thomhurst/route127-azure:latest")
     .WithAcceptLicenseAgreement(true)
     .WithConfig("Config.json")
     .Build();
```

### Java

Use a generic container, which starts only Route127.Azure:

```java title="testcontainers-java/src/test/java/route127/WithoutSqlServerTest.java"
GenericContainer<?> container = new GenericContainer<>("ghcr.io/thomhurst/route127-azure:latest")
    .withExposedPorts(5672, 5300)
    .withCopyFileToContainer(MountableFile.forHostPath("../Config.json", 0644), "/ServiceBus_Emulator/ConfigFiles/Config.json")
    .waitingFor(Wait.forHttp("/health").forPort(5300));
```

Change `../Config.json` to the path of your file. Port 5672 is for messages, and port 5300 for administration. Build the connection string from `getHost()` and `getMappedPort(...)`, as [the test](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-java/src/test/java/route127/WithoutSqlServerTest.java) does.

To keep `ServiceBusEmulatorContainer`, with its SQL Server container, name the image like this. **Without `asCompatibleSubstituteFor`, Testcontainers refuses the image:**

```diff title="testcontainers-java/src/test/java/route127/ServiceBusModuleTest.java"
-DockerImageName image = DockerImageName.parse("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest");
+DockerImageName image = DockerImageName.parse("ghcr.io/thomhurst/route127-azure:latest")
+    .asCompatibleSubstituteFor("mcr.microsoft.com/azure-messaging/servicebus-emulator");
```

Then pass `image` to `new ServiceBusEmulatorContainer(image)`.

### Go, Node.js and Python

Use the generic container of Testcontainers. These tests are complete examples:

| Language | Without SQL Server | The Service Bus module |
|---|---|---|
| Go | [`without_sql_server_test.go`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-go/without_sql_server_test.go) | [`service_bus_module_test.go`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-go/service_bus_module_test.go), which starts SQL Server |
| Node.js | [`generic-container.test.js`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-node/generic-container.test.js) | [`service-bus-module.test.js`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-node/service-bus-module.test.js), with a container that does nothing instead of SQL Server |
| Python | [`test_generic_container.py`](https://github.com/thomhurst/Route127/blob/main/tests/integrations/testcontainers-python/test_generic_container.py) | Testcontainers for Python has none |

They read the name of the image from a variable. Use `ghcr.io/thomhurst/route127-azure:latest`.

## Aspire

Use the package [`Route127.Azure.Aspire.Hosting`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Aspire.Hosting/README.md), and call `RunAsRoute127()` instead of `RunAsEmulator()`. It starts only Route127.Azure.

To keep `RunAsEmulator`, change the image. It still starts SQL Server, and accepts its licence. **Set the registry too.** `WithImage` alone keeps `mcr.microsoft.com`, and Docker cannot find the image there:

```diff title="aspire/AppHost/Program.cs"
-var messaging = builder.AddAzureServiceBus("messaging").RunAsEmulator();
+var messaging = builder.AddAzureServiceBus("messaging").RunAsEmulator(emulator => emulator
+    .WithImageRegistry("ghcr.io")
+    .WithImage("thomhurst/route127-azure", "latest"));
```

## What can differ

- [Known differences](compatibility.md#known-differences) lists where Route127.Azure does not behave like Azure Service Bus.
- [Configuration](configuration.md#variables-of-microsofts-emulator) lists the variables of Microsoft's emulator, and which of them have no effect.
