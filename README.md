<p align="center">
  <img src="docs/images/route127.svg" alt="Route127: a red number 127 bus carrying envelopes, with more envelopes queueing at the bus stop" width="100%">
</p>

# Route127

[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE)

Lightweight, in-memory service bus emulators for development and testing.

The first is **Route127.Azure**, which emulates Azure Service Bus. The aim is for an application using an official Azure Service Bus SDK to work against it by changing only the connection string.

> [!IMPORTANT]
> **Route127 is at an early stage.** Clients can send messages to queues and topics, one at a time or in a batch, over TCP or WebSockets, schedule and cancel them, and peek, receive, complete, abandon and dead-letter them from queues and subscriptions, and renew their locks. Sessions work, including session state, and so do transactions, including across entities. Clients can manage the rules of a subscription over the messaging connection, for example with `ServiceBusRuleManager`. `ServiceBusAdministrationClient` can manage queues, topics, subscriptions and rules, and read their counts. Duplicate detection, message time-to-live, auto-forwarding and the automatic deletion of idle entities work too. The other features below do not work yet, and no Docker image or NuGet package has been published. Follow [the tracking issue](https://github.com/thomhurst/Route127/issues/1) for progress.

## What it will do

Route127.Azure is planned in two forms, both using the same broker and protocol code:

- **Docker image:** works with any language. It is designed as a drop-in replacement for Microsoft's Service Bus emulator, with the same `Config.json`, ports and connection string.
- **NuGet package:** runs inside a .NET application's own process, mainly for tests. Tests can control its clock through `TimeProvider`.

Two more NuGet packages start the Docker image from .NET: `Route127.Azure.Testcontainers` for tests, and `Route127.Azure.Aspire.Hosting` for Aspire.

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

The main compatibility target is the .NET SDK, `Azure.Messaging.ServiceBus`. The Python, JavaScript and Go SDKs are tested with a [shared list of scenarios](tests/interop/scenarios.md). The Java SDK is tested with a [smoke test](tests/interop/java/README.md#smoke-test) on every pull request, and with [Microsoft's own tests](tests/interop/java/README.md) every night.

### What it is not for

Route127 is not a production message broker. All state is in memory and is lost when it stops.

It also gives no protection. It accepts every shared access key and token, and checks no rights. The management API also answers web pages of any origin. Do not make its ports available to a network that you do not trust.

## Building from source

You need the .NET SDK version in [`global.json`](global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

### Docker image

```shell
docker build -f docker/Dockerfile -t route127-azure:local .
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 route127-azure:local
```

`curl http://localhost:5300/health` then reports whether the server is ready. Clients connect with this string, where `SAS_KEY_VALUE` is literal text:

```text
Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

[Connect with an SDK](docs/connecting.md) explains this string and when it needs a port, and has a complete program for .NET, Java, Python, JavaScript and Go.

[Configuration](docs/configuration.md) lists the [ports](docs/configuration.md#ports), and every other setting of the container.

#### AMQP over WebSockets

Every port also accepts AMQP over WebSockets, at `/$servicebus/websocket`. [Connect with an SDK](docs/connecting.md) has the settings for each SDK. All of them are tested over WebSockets on every change to the server.

#### TLS

Some clients use TLS even with `UseDevelopmentEmulator=true`, such as Java over WebSockets. For them, turn on [the port with TLS](docs/configuration.md#tls). That section also shows how to get its certificate as `route127.pem`.

Then [make the client trust the certificate](docs/connecting.md#tls).

#### Configuration

The container reads the same `Config.json` as Microsoft's emulator. [Configuration](docs/configuration.md) describes that file, the environment variables, [memory](docs/configuration.md#memory), [TLS](docs/configuration.md#tls) and the [log](docs/configuration.md#log).

To switch a Docker Compose file from Microsoft's emulator, change only the image:

```yaml
services:
  emulator:
    image: route127-azure:local # was mcr.microsoft.com/azure-messaging/servicebus-emulator:latest
    volumes:
      - "./Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json"
    ports:
      - "5672:5672"
      - "5300:5300"
    environment:
      SQL_SERVER: mssql
      MSSQL_SA_PASSWORD: "${MSSQL_SA_PASSWORD}"
      ACCEPT_EULA: "${ACCEPT_EULA}"
```

You can also remove the SQL Server service and [the variables for it](docs/configuration.md#variables-of-microsofts-emulator), because Route127 ignores them. Until an image is published, remove `pull_policy: always` if your file has it, because Docker cannot pull a local image.

#### Tests and measurements

`docker/test.sh` tests the image, and [`bench/Footprint`](bench/README.md#footprint) measures its size, start-up time and memory.

## Contributing

Work is split into [GitHub issues](https://github.com/thomhurst/Route127/issues), each with its own specification. Start with [the tracking issue](https://github.com/thomhurst/Route127/issues/1), which lists them in order, and read [AGENTS.md](AGENTS.md) for the requirements, technical decisions and testing rules.

Behaviour that could not be confirmed against Azure Service Bus is recorded in [docs/compatibility.md](docs/compatibility.md).

## Licence

[MIT](LICENSE)

Route127.Azure is an independent project. It is not made, endorsed or supported by Microsoft. Azure and Azure Service Bus are trademarks of Microsoft.

It was built from public sources: the source code of the SDKs, documentation and the AMQP 1.0 specification. It contains no code from Microsoft's emulator. The Docker image has that emulator's default `Config.json`, which has the MIT licence. [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) lists the material from other projects.

It is for development and testing, not for production.
