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

`ServiceBusAdministrationClient` needs a port, `Endpoint=sb://localhost:5672;` or `Endpoint=sb://localhost:5300;`, with the same other parts. `ServiceBusClient` accepts the string with port 5672 too, so one string can serve both.

| Port | Use |
|---|---|
| 5672 | AMQP, and the same HTTP as port 5300. Without TLS |
| 5300 | HTTP: the management API and `/health`. Set `EMULATOR_HTTP_PORT` to change it |
| 5671 | The same as port 5672, with TLS. Off by default: see [TLS](#tls) |

#### AMQP over WebSockets

Every port also accepts AMQP over WebSockets, at `/$servicebus/websocket`. These settings are for a port without TLS, where the URL starts with `ws://`, except for Java, which needs the port with TLS:

| SDK | Settings |
|---|---|
| .NET | `TransportType = ServiceBusTransportType.AmqpWebSockets`, and the port in the connection string: `Endpoint=sb://localhost:5672;...`. Without a port, the client uses 80 |
| Java | The client always uses TLS, so turn on [TLS](#tls). Then `transportType(AmqpTransportType.AMQP_WEB_SOCKETS)`, and the port with TLS in the connection string: `Endpoint=sb://localhost:5671;...`. With `UseDevelopmentEmulator=true`, the client accepts any certificate |
| Python | `transport_type=TransportType.AmqpOverWebsocket` and `custom_endpoint_address="sb://localhost:5672"`. The client ignores a port in the connection string and uses 80 |
| Go | Open the WebSocket in `NewWebSocketConn`, with the URL `ws://localhost:5672/$servicebus/websocket`. The URL that the client passes to it is for TLS |
| JavaScript | The client always asks for a `wss://` URL, so pass it a class that changes the URL, as [below](#websockets-in-javascript). Or turn on [TLS](#tls) |

All of these SDKs are tested over WebSockets on every change to the server.

##### WebSockets in JavaScript

```js
class PlainWebSocket extends WebSocket {
  constructor(url, protocols) {
    super(url.replace(/^wss:/, "ws:"), protocols);
  }
}

const client = new ServiceBusClient(connectionString, { webSocketOptions: { webSocket: PlainWebSocket } });
```

The connection string needs the port: `Endpoint=sb://localhost:5672;...`. Node.js has had a `WebSocket` of its own since version 22.

#### TLS

Some clients never connect without TLS, even with `UseDevelopmentEmulator=true`: Java and JavaScript over WebSockets, and the administration clients of Java, Python, Go, and JavaScript before 7.10.0. For them, turn on a port with TLS. It accepts AMQP, AMQP over WebSockets, the management API and `/health`.

The quickest way is a certificate that the server creates when it starts:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 -p 5671:5671 -e ROUTE127_TLS_SELF_SIGNED=true route127-azure:local
curl -o route127.pem http://localhost:5300/.route127/certificate.pem
```

Each start creates a new certificate, so get it again after a restart. The download is not encrypted, so do it only over a network that you trust. To check the file, compare its SHA-256 fingerprint with the one in the log of the container. It is valid for `localhost`, `127.0.0.1`, `::1`, `host.docker.internal`, `servicebus-emulator` and the host name of the container.

| Variable | Default | Meaning |
|---|---|---|
| `ROUTE127_TLS_SELF_SIGNED` | `false` | `true` creates a certificate |
| `ROUTE127_TLS_SELF_SIGNED_HOSTS` | | More DNS names or IP addresses for that certificate, separated by commas, for example the name of a Compose service |
| `ROUTE127_TLS_CERT_PATH` | | Your own certificate instead: a PEM file, with any intermediates after the certificate of the server, or a PFX file |
| `ROUTE127_TLS_KEY_PATH` | | The private key as a PEM file. Without it, the key is in the PEM file of the certificate |
| `ROUTE127_TLS_CERT_PASSWORD` | | The password of the PFX file or of the encrypted PEM key. It is never logged |
| `ROUTE127_TLS_PORT` | `5671` | The port inside the container |

TLS needs more memory for each connection, so the port accepts fewer of them in a small container: 1,331 with `docker run -m 512m`, and 5,000 from 2 GB on. It closes further connections at once, and logs a warning.

User 1654 must be able to read the mounted files. A setting that cannot be used, or that has no effect, stops the server with an error that names the variable. An expired certificate gives only a warning. The server reads the files once, when it starts.

Then make the client trust the certificate, and leave out `UseDevelopmentEmulator=true` where the client would turn TLS off:

| Client | Trust | Address |
|---|---|---|
| .NET | `CertificateValidationCallback`. Over WebSockets and for administration the machine must trust the certificate, on Linux for example with `SSL_CERT_FILE` | Port 5671. For another port, or with WebSockets, set `CustomEndpointAddress = new Uri("sb://localhost:5671")`. The administration client uses the port in the connection string |
| Java | `-Djavax.net.ssl.trustStore` | The port in the connection string. The administration client always uses port 443, so publish it with `-p 443:5671` |
| Python | `connection_verify="route127.pem"`, or `REQUESTS_CA_BUNDLE` for administration | Port 5671. The administration client uses the port in the connection string |
| JavaScript | `NODE_EXTRA_CA_CERTS` | The port in the connection string: `Endpoint=sb://localhost:5671;...` |
| Go | `SSL_CERT_FILE`, on Linux | The port in the connection string. For AMQP, also set `TLSConfig: &tls.Config{ServerName: "localhost"}` in the `ClientOptions`, because the client otherwise expects the port in the name of the certificate |

[`tests/interop/tls`](tests/interop/tls) has a small program for each of these languages, which CI runs. They test .NET and JavaScript over WebSockets, Java, Python, Go and JavaScript over AMQP, and administration with Java, Python and Go. The conformance tests cover the other uses of .NET.

#### Configuration

The container reads the same `Config.json` as Microsoft's emulator, from `/ServiceBus_Emulator/ConfigFiles/Config.json`, once at start-up. The image has Microsoft's default file, with `queue.1`, and `topic.1` with four subscriptions. Mount your own file to replace it. If a file is not valid, the container stops and prints every error with its JSON path.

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

`ACCEPT_EULA`, `SQL_SERVER`, `MSSQL_SA_PASSWORD` and `SQL_WAIT_INTERVAL` are accepted and ignored. Route127 has no EULA and never connects to SQL Server, so you can also remove these variables and the SQL Server service. Until an image is published, remove `pull_policy: always` if your file has it, because Docker cannot pull a local image.

#### Memory

All data is in memory. When messages and other data of clients have used the memory budget, the server refuses new messages with `com.microsoft:server-busy`, which the SDKs report as busy and try again. It never drops a message that it has accepted. Sending works again when clients have received or deleted enough to be below 90% of the budget.

The budget is 40% of the memory that .NET gives the server, which is 75% of the memory limit of the container. For `docker run -m 512m` that is 153 MB, enough for about 120,000 messages of 1 KB. The server needs the rest while clients send and receive, so a larger budget makes it [more likely to run out of memory](docs/performance.md#the-default-memory-budget). `ROUTE127_MEMORY_BUDGET_MB` sets another value, and the log shows it at start-up.

After a load peak, when most messages are gone and none was sent or delivered for 10 to 20 seconds, the container gives the memory that it no longer needs back to the system.

A queue or topic that has reached its own `MaxSizeInMegabytes` refuses messages with `amqp:resource-limit-exceeded` instead, which the SDKs do not try again.

#### Log

The container writes one line for each event to standard output. `ROUTE127_LOG_LEVEL` sets the lowest level: `Trace`, `Debug`, `Information` (the default), `Warning`, `Error` or `None`. Upper and lower case are the same. The events of ASP.NET Core below `Warning` appear only with `Debug` and `Trace`. The line `Emulator Service is Successfully Up!` appears at every level.

```text
2026-12-22T18:30:00.123Z Information Route127.Azure.EmulatorServer: Route127.Azure 1.0.0 (commit 0123abc) is listening for AMQP on port 5672 and HTTP on port 5300, with the server garbage collector. Version=1.0.0 Commit=0123abc AmqpPort=5672 HttpPort=5300 GarbageCollector=server
```

| Level | What it adds |
|---|---|
| `Error` | Unexpected failures, with a stack trace |
| `Warning` | The memory budget is used up or has room again, a queue or topic is full (at most once a minute each), a dead-letter reason does not fit in its message (at most once a minute for each queue, topic or subscription), a connection closed because of a protocol error (at most 10 a minute; `Debug` has them all), and settings that are wrong or ignored |
| `Information` | Start and stop, and entities that are created, updated or deleted. Sending and receiving messages adds no lines |
| `Debug` | Connections, sessions, links, refused requests, token checks, management requests, and messages that expired, were dead-lettered or were forwarded |
| `Trace` | Each AMQP frame, sent message, delivery and settlement |

The server's own events never contain keys, tokens, passwords or message bodies, at any level. Names that clients choose are cut at 256 characters, and control characters in them are escaped.

If the output is blocked, the server continues and drops lines when its queue is full. A `Warning` then says how many, with the time of the first one. Logging scopes are not in the output. A very long line ends in `...(cut)`, which can be inside a quoted value.

When `Logging.Type` in `Config.json` includes `File`, as in the default file, the same lines also go to `/home/app/EmulatorLogs/route127.log`. At 10 MB that file becomes `route127.1.log` and a new one starts. At most 5 files are kept. The empty `route127.lock` stops a second container from using the same files. Standard output always has the log, whatever `Logging.Type` says.

To keep the files, mount a named volume at `/home/app/EmulatorLogs`, or a host directory that user 1654 can write to. Use one volume for each container. If the directory cannot be written, for example with `--read-only`, the server logs one `Warning` and continues without the files.

#### Security and hardware

The container runs as a non-root user and needs no writable file system or capabilities, so it also works with `--read-only --cap-drop ALL`.

On x64 the image needs a CPU that supports x86-64-v2, which .NET 11 requires. A very old CPU, or a virtual machine that hides newer instructions from its guest, cannot run it.

`docker/test.sh` tests the image, and [`bench/Footprint`](bench/README.md#footprint) measures its size, start-up time and memory.

## Contributing

Work is split into [GitHub issues](https://github.com/thomhurst/Route127/issues), each with its own specification. Start with [the tracking issue](https://github.com/thomhurst/Route127/issues/1), which lists them in order, and read [AGENTS.md](AGENTS.md) for the requirements, technical decisions and testing rules.

Behaviour that could not be confirmed against Azure Service Bus is recorded in [docs/compatibility.md](docs/compatibility.md).

## Licence

[MIT](LICENSE)

Route127 is an independent project. It is not affiliated with or endorsed by Microsoft.
