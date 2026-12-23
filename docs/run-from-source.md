---
title: Run from source
description: Build and run Route127.Azure from its source code.
---

No image or package has been published yet, so the only way to run Route127.Azure is to build it. For now, clients can send messages to queues and topics, one at a time or in a batch, over TCP or WebSockets, schedule and cancel them, and peek, receive, complete, abandon and dead-letter them from queues and subscriptions, and renew their locks. They can also use sessions, including session state, and manage queues, topics, subscriptions and rules, and the rules of a subscription over AMQP too. Duplicate detection and message time-to-live work too.

## Docker image

You need Docker. From the root of [the repository](https://github.com/thomhurst/Route127):

```shell
docker build -f docker/Dockerfile -t route127-azure:local .
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 route127-azure:local
```

Then check that the server is ready:

```shell
curl http://localhost:5300/health
```

Clients connect with this string, where `SAS_KEY_VALUE` is literal text:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

`ServiceBusAdministrationClient` needs a port, `Endpoint=sb://localhost:5672;` or `Endpoint=sb://localhost:5300;`, with the same other parts. `ServiceBusClient` accepts the string with port 5672 too, so one string can serve both.

| Port | Use |
|---|---|
| 5672 | AMQP, and the same HTTP as port 5300. Without TLS |
| 5300 | HTTP: the management API and `/health`. Set `EMULATOR_HTTP_PORT` to change it |

### AMQP over WebSockets

Both ports also accept AMQP over WebSockets, at `/$servicebus/websocket`. There is no TLS yet ([#50](https://github.com/thomhurst/Route127/issues/50)), so the URL starts with `ws://`.

| SDK | Settings |
|---|---|
| .NET | `TransportType = ServiceBusTransportType.AmqpWebSockets`, and the port in the connection string: `Endpoint=sb://localhost:5672;...`. Without a port, the client uses 80 |
| Java | `transportType(AmqpTransportType.AMQP_WEB_SOCKETS)`. Without a port in the connection string, the client uses 5672 |
| Python | `transport_type=TransportType.AmqpOverWebsocket` and `custom_endpoint_address="sb://localhost:5672"`. The client ignores a port in the connection string and uses 80 |
| Go | Open the WebSocket in `NewWebSocketConn`, with the URL `ws://localhost:5672/$servicebus/websocket`. The URL that the client passes to it is for TLS |
| JavaScript | Not possible yet, because the client always uses TLS |

.NET and Python are tested on every change to the server. The settings of the others come from the source code of the SDKs, and were not run.

### Configuration

To use your own entities, mount a `Config.json` for Microsoft's emulator:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 \
  -v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" route127-azure:local
```

Without one, the image uses Microsoft's default file. The server also reads this path when it runs outside a container.

Set `ROUTE127_LOG_LEVEL` to `Trace`, `Debug`, `Information` (the default), `Warning`, `Error` or `None` to choose what the container logs.

When `Logging.Type` in `Config.json` includes `File`, the log also goes to `/home/app/EmulatorLogs`. Mount a volume there to keep it. The server continues without the files when it cannot write there.

The container runs as a non-root user and needs no writable file system or capabilities, so it also works with `--read-only --cap-drop ALL`.

On x64 the image needs a CPU that supports x86-64-v2, which .NET 11 requires.

### Testcontainers, Aspire and Docker Compose

[`tests/integrations`](https://github.com/thomhurst/Route127/tree/main/tests/integrations) has tested examples for Docker Compose, Aspire, and Testcontainers for .NET, Java, Go, Node.js and Python. Use the ones without SQL Server where you can: Route127.Azure never connects to it.

## Build and test

You need the .NET SDK version in [`global.json`](https://github.com/thomhurst/Route127/blob/main/global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

[AGENTS.md](https://github.com/thomhurst/Route127/blob/main/AGENTS.md) has the other commands, the requirements and the testing rules.
