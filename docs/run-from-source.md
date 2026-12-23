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

`ServiceBusAdministrationClient` needs a port, `Endpoint=sb://localhost:5672;` or `Endpoint=sb://localhost:5300;`, with the same other parts. `ServiceBusClient` accepts the string with port 5672 too, so one string can serve both.

| Port | Use |
|---|---|
| 5672 | AMQP, and the same HTTP as port 5300. Without TLS |
| 5300 | HTTP: the management API and `/health`. Set `EMULATOR_HTTP_PORT` to change it |
| 5671 | The same as port 5672, with TLS. Off by default: see [TLS](#tls) |

### AMQP over WebSockets

Every port also accepts AMQP over WebSockets, at `/$servicebus/websocket`. These settings are for a port without TLS, where the URL starts with `ws://`, except for Java, which needs the port with TLS:

| SDK | Settings |
|---|---|
| .NET | `TransportType = ServiceBusTransportType.AmqpWebSockets`, and the port in the connection string: `Endpoint=sb://localhost:5672;...`. Without a port, the client uses 80 |
| Java | The client always uses TLS, so turn on [TLS](#tls). Then `transportType(AmqpTransportType.AMQP_WEB_SOCKETS)`, and the port with TLS in the connection string: `Endpoint=sb://localhost:5671;...`. With `UseDevelopmentEmulator=true`, the client accepts any certificate |
| Python | `transport_type=TransportType.AmqpOverWebsocket` and `custom_endpoint_address="sb://localhost:5672"`. The client ignores a port in the connection string and uses 80 |
| Go | Open the WebSocket in `NewWebSocketConn`, with the URL `ws://localhost:5672/$servicebus/websocket`. The URL that the client passes to it is for TLS |
| JavaScript | The client always asks for a `wss://` URL, so pass it a class that changes the URL, as [below](#websockets-in-javascript). Or turn on [TLS](#tls) |

All of these SDKs are tested over WebSockets on every change to the server.

#### WebSockets in JavaScript

```js
class PlainWebSocket extends WebSocket {
  constructor(url, protocols) {
    super(url.replace(/^wss:/, "ws:"), protocols);
  }
}

const client = new ServiceBusClient(connectionString, { webSocketOptions: { webSocket: PlainWebSocket } });
```

The connection string needs the port: `Endpoint=sb://localhost:5672;...`. Node.js has had a `WebSocket` of its own since version 22.

### TLS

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

User 1654 must be able to read the mounted files. A setting that cannot be used, or that has no effect, stops the server with an error that names the variable. An expired certificate gives only a warning. The server reads the files once, when it starts.

Then make the client trust the certificate, and leave out `UseDevelopmentEmulator=true` where the client would turn TLS off:

| Client | Trust | Address |
|---|---|---|
| .NET | `CertificateValidationCallback`. Over WebSockets and for administration the machine must trust the certificate, on Linux for example with `SSL_CERT_FILE` | Port 5671. For another port, or with WebSockets, set `CustomEndpointAddress = new Uri("sb://localhost:5671")`. The administration client uses the port in the connection string |
| Java | `-Djavax.net.ssl.trustStore` | The port in the connection string. The administration client always uses port 443, so publish it with `-p 443:5671` |
| Python | `connection_verify="route127.pem"`, or `REQUESTS_CA_BUNDLE` for administration | Port 5671. The administration client uses the port in the connection string |
| JavaScript | `NODE_EXTRA_CA_CERTS` | The port in the connection string: `Endpoint=sb://localhost:5671;...` |
| Go | `SSL_CERT_FILE`, on Linux | The port in the connection string. For AMQP, also set `TLSConfig: &tls.Config{ServerName: "localhost"}` in the `ClientOptions`, because the client otherwise expects the port in the name of the certificate |

[`tests/interop/tls`](https://github.com/thomhurst/Route127/tree/main/tests/interop/tls) has a small program for each of these languages, which CI runs. They test .NET and JavaScript over WebSockets, Java, Python, Go and JavaScript over AMQP, and administration with Java, Python and Go. The conformance tests cover the other uses of .NET.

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

## In a .NET process

`Route127.Azure` can also run inside a .NET 10 or .NET 11 application, without Docker. The package is not on nuget.org yet, so create it with `dotnet pack src/Route127.Azure -c Release -o <directory>` and add that directory as a [package source](https://learn.microsoft.com/en-us/nuget/reference/nuget-config-file#packagesources), or add a project reference to `src/Route127.Azure/Route127.Azure.csproj`. Each test can then have a server of its own, and control its clock:

```csharp
var time = new FakeTimeProvider(DateTimeOffset.UtcNow);

await using var bus = await Route127Azure.StartAsync(options =>
{
    options.TimeProvider = time;
    options.AddQueue("orders", q => q.LockDuration = TimeSpan.FromMinutes(1));
});

await using var client = new ServiceBusClient(bus.ConnectionString);
var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);

// Ends every message lock that started before now.
time.Advance(TimeSpan.FromMinutes(1));
```

- **Ports:** the server listens only on the loopback interface, on free ports. Set `AmqpPort` and `HttpPort` for fixed ones.
- **Entities:** add them in code, or set `ConfigPath` or `ConfigJson` to a `Config.json`. You can use both.
- **Clock:** it controls locks, time-to-live, scheduled messages and duplicate detection. Connections, receive time-outs and retries use the system clock, so start the clock at the current time.
- **Processors:** `ServiceBusProcessor` renews locks by the system clock. Tests that advance the clock are most predictable with `ServiceBusReceiver`.

## Build and test

You need the .NET SDK version in [`global.json`](https://github.com/thomhurst/Route127/blob/main/global.json) and the .NET 10 runtimes. From the repository root:

```shell
dotnet build Route127.slnx -c Release
dotnet test --solution Route127.slnx -c Release
```

[AGENTS.md](https://github.com/thomhurst/Route127/blob/main/AGENTS.md) has the other commands, the requirements and the testing rules.
