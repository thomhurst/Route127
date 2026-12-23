<p align="center">
  <img src="docs/images/route127.svg" alt="Route127: a red number 127 bus carrying envelopes, with more envelopes queueing at the bus stop" width="100%">
</p>

# Route127

[![Licence: MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE)

Lightweight, in-memory service bus emulators for development and testing.

The first is **Route127.Azure**, which emulates Azure Service Bus. An application that uses an official Azure Service Bus SDK works against it with a different connection string.

It starts quickly, uses little memory, and needs neither SQL Server nor an Azure subscription.

> [!NOTE]
> Route127 is new, and its version is below 1.0. [Compatibility](docs/compatibility.md) lists what works, what does not, and the SDK versions that are tested.

## Quick start

You need Docker and the .NET SDK. For Java, Python, JavaScript or Go, do step 1 and then use the program for [your SDK](docs/connecting.md).

**1. Start the server.** It has a queue with the name `queue.1`.

```shell
docker run -d --rm --name route127 -p 5672:5672 -p 5300:5300 ghcr.io/thomhurst/route127-azure:latest
```

**2. Create a project.**

```shell
dotnet new console -o hello-service-bus
cd hello-service-bus
dotnet add package Azure.Messaging.ServiceBus
```

**3. Replace `Program.cs`** with this program, which sends a message and receives it:

```csharp title="dotnet/Messages.cs"
using Azure.Messaging.ServiceBus;

const string ConnectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

await using var client = new ServiceBusClient(ConnectionString);

await using var sender = client.CreateSender("queue.1");
await sender.SendMessageAsync(new ServiceBusMessage("Hello from .NET"));

await using var receiver = client.CreateReceiver("queue.1");
var message = await receiver.ReceiveMessageAsync();
Console.WriteLine($"Received: {message.Body}");
await receiver.CompleteMessageAsync(message);
```

`SAS_KEY_VALUE` is literal text. Every key is accepted.

**4. Run it.**

```shell
dotnet run
```

```text
Received: Hello from .NET
```

**5. Stop the server.** Its messages are lost.

```shell
docker stop route127
```

## Where to go next

| You want to | Read |
|---|---|
| Replace Microsoft's emulator in `docker run`, Compose, Testcontainers or Aspire | [Switch from Microsoft's emulator](docs/switching.md) |
| Use Java, Python, JavaScript or Go, WebSockets, TLS or the administration client | [Connect with an SDK](docs/connecting.md) |
| Have your own queues and topics, or change a setting | [Configuration](docs/configuration.md) |
| Run it inside a .NET test, without Docker, and control its clock | [Run inside a .NET process](docs/in-process.md) |
| Know what differs from Azure Service Bus | [Compatibility](docs/compatibility.md) |
| Solve a problem | [Troubleshooting](docs/troubleshooting.md) |

The same pages are on [the documentation site](https://route127.tomlonghurst.dev/docs).

## What you can install

| Form | Name | Use |
|---|---|---|
| Docker image | `ghcr.io/thomhurst/route127-azure:latest`, with a copy at `docker.io/tomhurst/route127-azure` | Any language. It takes the place of Microsoft's emulator, with the same `Config.json`, ports and connection string |
| NuGet package | `Route127.Azure` | .NET tests, inside the test process |
| NuGet package | [`Route127.Azure.Testcontainers`](src/Route127.Azure.Testcontainers/README.md) | Starts the image from a .NET test |
| NuGet package | [`Route127.Azure.Aspire.Hosting`](src/Route127.Azure.Aspire.Hosting/README.md) | Starts the image from an Aspire AppHost |

`latest` is the newest release. To get the same server each time, use the number of a [release](https://github.com/thomhurst/Route127/releases) instead.

## What works

- Queues, topics and subscriptions
- Peek-lock and receive-and-delete, lock renewal, dead-lettering and message time-to-live
- SQL and correlation filters
- Sessions, including session state
- Scheduled messages, deferral, duplicate detection and auto-forwarding
- Transactions, including across entities
- The management API used by `ServiceBusAdministrationClient`
- AMQP over WebSockets, and optional TLS

The main compatibility target is the .NET SDK, `Azure.Messaging.ServiceBus`. The Python, JavaScript and Go SDKs are tested with a [shared list of scenarios](tests/interop/scenarios.md). The Java SDK is tested with a [smoke test](tests/interop/java/README.md#smoke-test) on every pull request, and with [Microsoft's own tests](tests/interop/java/README.md) every night.

## What it is not for

Route127 is not a production message broker. All state is in memory and is lost when it stops.

It also gives no protection. It accepts every shared access key and token, and checks no rights. The management API also answers web pages of any origin. Do not make its ports available to a network that you do not trust.

## Building from source

You need the .NET SDK version in [`global.json`](global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
docker build -f docker/Dockerfile -t route127-azure:local .
```

[Run from source](docs/run-from-source.md) has more.

## Contributing

Work is split into [GitHub issues](https://github.com/thomhurst/Route127/issues), each with its own specification. Start with [the tracking issue](https://github.com/thomhurst/Route127/issues/1), which lists them in order, and read [AGENTS.md](AGENTS.md) for the requirements, technical decisions and testing rules.

Behaviour that could not be confirmed against Azure Service Bus is recorded in [docs/compatibility.md](docs/compatibility.md).

## Licence

[MIT](LICENSE)

Route127.Azure is an independent project. It is not made, endorsed or supported by Microsoft. Azure and Azure Service Bus are trademarks of Microsoft.

It was built from public sources: the source code of the SDKs, documentation and the AMQP 1.0 specification. It contains no code from Microsoft's emulator. The Docker image has that emulator's default `Config.json`, which has the MIT licence. [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md) lists the material from other projects.

It is for development and testing, not for production.
