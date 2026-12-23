---
title: Connect with an SDK
description: The connection string of Route127.Azure, and a tested program for the .NET, Java, Python, JavaScript and Go SDKs.
---

Each section below has a complete program for one of the official Azure Service Bus SDKs. CI runs all of them against the Docker image, without changes.

First [start the server](run-from-source.md#docker-image). The programs use `queue.1`, which is in the default `Config.json`.

## Connection string

```text
Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

| Part | Meaning |
|---|---|
| `Endpoint=sb://localhost:5672` | The host and port of the server. See [when a port is needed](#when-a-port-is-needed) |
| `SharedAccessKeyName`, `SharedAccessKey` | The SDKs need both, but Route127.Azure accepts any values. `SAS_KEY_VALUE` is literal text, so you do not have to replace it |
| `UseDevelopmentEmulator=true` | Turns TLS off in most clients. The sections below name the exceptions. Leave it out to [connect with TLS](#tls) |

### When a port is needed

Port 5672 serves AMQP, AMQP over WebSockets and the management API, so the string above works for all of them.

- **Messages over AMQP:** you can leave the port out, as in the connection string of Microsoft's emulator. The clients then use 5672.
- **WebSockets and administration:** include the port, because the clients otherwise use the default port of HTTP or HTTPS. For administration, port 5300 works too.
- **Another port on your machine:** if you publish the container with `-p 5673:5672`, use `sb://localhost:5673`.

### From another container

Inside a container, `localhost` is that container. Put both containers on one Docker network, and use the name of the server's container or Compose service, with the port inside the container:

```text
Endpoint=sb://servicebus:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
```

Some programs below also have `localhost` outside the connection string. Change it there too.

This works with every SDK, with these limits:

- **.NET** needs 7.18.0, and **Go** needs 1.7.1. Older versions accept `UseDevelopmentEmulator=true` only with `localhost`.
- **Java** cannot use a name with an underscore, such as `service_bus`.

## .NET

```shell
dotnet add package Azure.Messaging.ServiceBus
```

| Use | Minimum version |
|---|---|
| Messages, on `localhost` | 7.17.3, the first with `UseDevelopmentEmulator` in its [source](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.17.3/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusConnectionStringProperties.cs) |
| Messages, on any host | 7.18.0, whose [source](https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.18.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusConnectionStringProperties.cs) no longer asks for `localhost` |
| Administration | 7.20.1, which [keeps the port](https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/CHANGELOG.md#7201-2025-06-12) of the connection string |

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

### WebSockets in .NET

Create the client with this transport:

```csharp title="dotnet/WebSockets.cs"
await using var client = new ServiceBusClient(ConnectionString, new ServiceBusClientOptions
{
    TransportType = ServiceBusTransportType.AmqpWebSockets,
});
```

### Administration in .NET

```csharp title="dotnet/Administration.cs"
using Azure.Messaging.ServiceBus.Administration;

const string ConnectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

var administration = new ServiceBusAdministrationClient(ConnectionString);
QueueProperties queue = await administration.CreateQueueAsync("orders");
Console.WriteLine($"Created: {queue.Name}");
```

## Java

```xml
<dependency>
  <groupId>com.azure</groupId>
  <artifactId>azure-messaging-servicebus</artifactId>
  <version>7.19.2</version>
</dependency>
```

The minimum version is 7.17.8, which [added support for the connection string](https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/CHANGELOG.md#7178-2025-01-09).

```java title="java/Messages.java"
import com.azure.messaging.servicebus.ServiceBusClientBuilder;
import com.azure.messaging.servicebus.ServiceBusMessage;
import java.time.Duration;

public final class Messages {
    private static final String CONNECTION_STRING =
        "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static void main(String[] args) {
        var builder = new ServiceBusClientBuilder().connectionString(CONNECTION_STRING);

        try (var sender = builder.sender().queueName("queue.1").buildClient();
            var receiver = builder.receiver().queueName("queue.1").disableAutoComplete().buildClient()) {
            sender.sendMessage(new ServiceBusMessage("Hello from Java"));

            for (var message : receiver.receiveMessages(1, Duration.ofSeconds(30))) {
                System.out.println("Received: " + message.getBody());
                receiver.complete(message);
            }
        }
    }
}
```

### WebSockets in Java

Over WebSockets the client always uses TLS, so [turn on the port with TLS](run-from-source.md#tls) and use 5671. With `UseDevelopmentEmulator=true` the client accepts any certificate, so you do not have to trust it. Change these parts of the program:

```java title="java/WebSockets.java"
import com.azure.core.amqp.AmqpTransportType;

private static final String CONNECTION_STRING =
    "Endpoint=sb://localhost:5671;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

var builder = new ServiceBusClientBuilder()
    .connectionString(CONNECTION_STRING)
    .transportType(AmqpTransportType.AMQP_WEB_SOCKETS);
```

### Administration in Java

The administration client always uses HTTPS and port 443. This policy changes the address of each request:

```java title="java/Administration.java"
import com.azure.core.util.UrlBuilder;
import com.azure.messaging.servicebus.administration.ServiceBusAdministrationClientBuilder;

public final class Administration {
    private static final String CONNECTION_STRING =
        "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

    public static void main(String[] args) {
        var administration = new ServiceBusAdministrationClientBuilder()
            .connectionString(CONNECTION_STRING)
            // The client always uses https://localhost.
            .addPolicy((context, next) -> {
                var request = context.getHttpRequest();
                request.setUrl(UrlBuilder.parse(request.getUrl()).setScheme("http").setPort(5672).toString());
                return next.process();
            })
            .buildClient();

        var queue = administration.createQueue("orders");
        System.out.println("Created: " + queue.getName());
    }
}
```

## Python

```shell
pip install azure-servicebus
```

The minimum version is 7.14.0, which [added support for the emulator](https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/CHANGELOG.md#7140-2025-02-13).

```python title="python/messages.py"
from azure.servicebus import ServiceBusClient, ServiceBusMessage

CONNECTION_STRING = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

with ServiceBusClient.from_connection_string(CONNECTION_STRING) as client:
    with client.get_queue_sender("queue.1") as sender:
        sender.send_messages(ServiceBusMessage("Hello from Python"))

    with client.get_queue_receiver("queue.1") as receiver:
        for message in receiver.receive_messages(max_message_count=1, max_wait_time=30):
            print(f"Received: {message}")
            receiver.complete_message(message)
```

### WebSockets in Python

Over WebSockets the client ignores the port of the connection string, so give it the address too. Change these parts of the program:

```python title="python/websockets.py"
from azure.servicebus import TransportType

with ServiceBusClient.from_connection_string(
    CONNECTION_STRING,
    transport_type=TransportType.AmqpOverWebsocket,
    custom_endpoint_address="sb://localhost:5672",
) as client:
```

### Administration in Python

The administration client always uses HTTPS. This program changes a private attribute, as [Microsoft's sample for its emulator](https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/Sample-Code-Snippets/Python/azure-service-bus-emulator-console-sample/sample-send-receive.py) does, so a new release of the SDK can break it. The alternative is [TLS](#tls).

```python title="python/administration.py"
from azure.servicebus.management import ServiceBusAdministrationClient

CONNECTION_STRING = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

with ServiceBusAdministrationClient.from_connection_string(CONNECTION_STRING) as administration:
    # The client always uses HTTPS, and has no public setting for it.
    administration._impl._client._base_url = "http://localhost:5672"

    queue = administration.create_queue("orders")
    print(f"Created: {queue.name}")
```

## JavaScript

```shell
npm install @azure/service-bus
```

| Use | Minimum version |
|---|---|
| Messages | A version that uses `@azure/core-amqp` 4.3.4, which [reads the port correctly](https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/core/core-amqp/CHANGELOG.md#434-2025-01-10). Without a port, 4.3.0 is enough, which [added support for the emulator](https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/core/core-amqp/CHANGELOG.md#430-2024-05-20). Tested from 7.9.3 |
| Administration | 7.10.0, whose [source](https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/src/serviceBusAtomManagementClient.ts#L2089-L2091) uses HTTP with `UseDevelopmentEmulator=true`. Older versions need [TLS](#tls) |

`@azure/core-amqp` is a dependency of the SDK, and a new installation gets a recent one. If a lock file keeps an older one, run `npm update @azure/core-amqp`.

```js title="javascript/messages.mjs"
import { ServiceBusClient } from "@azure/service-bus";

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

const client = new ServiceBusClient(connectionString);

await client.createSender("queue.1").sendMessages({ body: "Hello from JavaScript" });

const receiver = client.createReceiver("queue.1");
for (const message of await receiver.receiveMessages(1, { maxWaitTimeInMs: 30_000 })) {
  console.log(`Received: ${message.body}`);
  await receiver.completeMessage(message);
}

await client.close();
```

### WebSockets in JavaScript

The client always asks for a `wss://` address. This class connects without TLS instead. It extends the `WebSocket` that Node.js has had since version 22. Create the client with it:

```js title="javascript/websockets.mjs"
class PlainWebSocket extends WebSocket {
  constructor(url, protocols) {
    super(url.replace(/^wss:/, "ws:"), protocols);
  }
}

const client = new ServiceBusClient(connectionString, { webSocketOptions: { webSocket: PlainWebSocket } });
```

### Administration in JavaScript

```js title="javascript/administration.mjs"
import { ServiceBusAdministrationClient } from "@azure/service-bus";

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

const administration = new ServiceBusAdministrationClient(connectionString);
const queue = await administration.createQueue("orders");
console.log(`Created: ${queue.name}`);
```

## Go

```shell
go get github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus
```

The minimum version is 1.7.0, which [added support for the connection string](https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/CHANGELOG.md#170-2024-04-02), or 1.7.1 for [a host other than `localhost`](https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/CHANGELOG.md#171-2024-05-20).

```go title="go/messages/main.go"
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

func main() {
	ctx := context.Background()

	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close(ctx)

	sender, err := client.NewSender("queue.1", nil)
	if err != nil {
		log.Fatal(err)
	}
	err = sender.SendMessage(ctx, &azservicebus.Message{Body: []byte("Hello from Go")}, nil)
	if err != nil {
		log.Fatal(err)
	}

	receiver, err := client.NewReceiverForQueue("queue.1", nil)
	if err != nil {
		log.Fatal(err)
	}
	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	if err != nil {
		log.Fatal(err)
	}
	for _, message := range messages {
		fmt.Printf("Received: %s\n", message.Body)
		if err := receiver.CompleteMessage(ctx, message, nil); err != nil {
			log.Fatal(err)
		}
	}
}
```

### WebSockets in Go

The SDK has no WebSocket client of its own, and the address that it asks for is for TLS. This function uses the package `github.com/coder/websocket` and an address without TLS. Add it and the imports `net` and `github.com/coder/websocket`, and create the client with it:

```go title="go/websockets/main.go"
func dialWebSocket(ctx context.Context, _ azservicebus.NewWebSocketConnArgs) (net.Conn, error) {
	conn, _, err := websocket.Dial(ctx, "ws://localhost:5672/$servicebus/websocket",
		&websocket.DialOptions{Subprotocols: []string{"amqp"}})
	if err != nil {
		return nil, err
	}
	// Not ctx, because it ends when the client has connected.
	return websocket.NetConn(context.Background(), conn, websocket.MessageBinary), nil
}

client, err := azservicebus.NewClientFromConnectionString(connectionString,
	&azservicebus.ClientOptions{NewWebSocketConn: dialWebSocket})
```

### Administration in Go

The administration client always uses HTTPS. This transport changes the address of each request, as [Microsoft's sample for its emulator](https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/Sample-Code-Snippets/Go/azure-service-bus-emulator-console-sample/main.go) does:

```go title="go/administration/main.go"
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
)

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

// The client always uses https://.
type plainHTTP struct{}

func (plainHTTP) Do(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.URL.Scheme = "http"
	return http.DefaultClient.Do(request)
}

func main() {
	administration, err := admin.NewClientFromConnectionString(connectionString,
		&admin.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: plainHTTP{}}})
	if err != nil {
		log.Fatal(err)
	}

	queue, err := administration.CreateQueue(context.Background(), "orders", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Created: %s\n", queue.QueueName)
}
```

## TLS

Of the programs above, only Java over WebSockets needs TLS. To use it with the others, [turn on the port with TLS](run-from-source.md#tls) and save its certificate as `route127.pem`.

Then make the client trust the certificate, and leave out `UseDevelopmentEmulator=true` where the client would turn TLS off:

| Client | Trust | Address |
|---|---|---|
| .NET | `CertificateValidationCallback`. Over WebSockets and for administration the machine must trust the certificate, on Linux for example with `SSL_CERT_FILE` | Port 5671. For another port, or with WebSockets, set `CustomEndpointAddress = new Uri("sb://localhost:5671")`. The administration client uses the port in the connection string |
| Java | `-Djavax.net.ssl.trustStore` | The port in the connection string. The administration client always uses port 443, so publish it with `-p 443:5671` |
| Python | `connection_verify="route127.pem"`, or `REQUESTS_CA_BUNDLE` for administration | Port 5671. The administration client uses the port in the connection string |
| JavaScript | `NODE_EXTRA_CA_CERTS` | The port in the connection string: `Endpoint=sb://localhost:5671;...` |
| Go | `SSL_CERT_FILE`, on Linux | The port in the connection string. For AMQP, also set `TLSConfig: &tls.Config{ServerName: "localhost"}` in the `ClientOptions`, because the client otherwise expects the port in the name of the certificate |

[`tests/interop/tls`](https://github.com/thomhurst/Route127/tree/main/tests/interop/tls) has a small program for each of these languages, which CI runs. They test .NET and JavaScript over WebSockets, Java, Python, Go and JavaScript over AMQP, and administration with Java, Python and Go. The conformance tests cover the other uses of .NET.
