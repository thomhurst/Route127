---
title: Run from source
description: Build and run Route127.Azure from its source code.
---

No image or package has been published yet, so the only way to run Route127.Azure is to build it. For now, clients can send messages to queues and topics, one at a time or in a batch, over TCP or WebSockets, schedule and cancel them, and peek, receive, complete, abandon and dead-letter them from queues and subscriptions, and renew their locks. They can also use sessions, including session state, and manage queues, topics, subscriptions and rules, and the rules of a subscription over AMQP too. Duplicate detection, message time-to-live and auto-forwarding work too.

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

[Connect with an SDK](connecting.md) explains this string and when it needs a port, and has a complete program for .NET, Java, Python, JavaScript and Go.

[Configuration](configuration.md) lists the [ports](configuration.md#ports), and every other setting of the container.

### AMQP over WebSockets

Every port also accepts AMQP over WebSockets, at `/$servicebus/websocket`. [Connect with an SDK](connecting.md) has the settings for each SDK. All of them are tested over WebSockets on every change to the server.

### TLS

Some clients use TLS even with `UseDevelopmentEmulator=true`, such as Java over WebSockets. For them, turn on [the port with TLS](configuration.md#tls). That section also shows how to get its certificate as `route127.pem`.

Then [make the client trust the certificate](connecting.md#tls).

### Configuration

To use your own entities, mount a `Config.json` for Microsoft's emulator:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 \
  -v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" route127-azure:local
```

[Configuration](configuration.md) describes this file, the environment variables, [memory](configuration.md#memory) and the [log](configuration.md#log).

### Testcontainers, Aspire and Docker Compose

Two .NET packages start only this container, and no SQL Server. They are not on nuget.org yet, so pack them from the source, as [below](#in-a-net-process), and pass them the image that you built:

- [`Route127.Azure.Testcontainers`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Testcontainers/README.md): `new Route127ServiceBusBuilder("route127-azure:local")`
- [`Route127.Azure.Aspire.Hosting`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure.Aspire.Hosting/README.md): `builder.AddAzureServiceBus("messaging").RunAsRoute127(container => container.WithImageRegistry(null).WithImage("route127-azure", "local"))`

For other tools and languages, or to change nothing but the image name of an existing setup:

[`tests/integrations`](https://github.com/thomhurst/Route127/tree/main/tests/integrations) has tested examples for Docker Compose, Aspire, and Testcontainers for .NET, Java, Go, Node.js and Python. Use the ones without SQL Server where you can: Route127.Azure never connects to it.

## In a .NET process

`Route127.Azure` can also run inside a .NET application, without Docker. See [Run inside a .NET process](in-process.md).

## Build and test

You need the .NET SDK version in [`global.json`](https://github.com/thomhurst/Route127/blob/main/global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

[AGENTS.md](https://github.com/thomhurst/Route127/blob/main/AGENTS.md) has the other commands, the requirements and the testing rules.
