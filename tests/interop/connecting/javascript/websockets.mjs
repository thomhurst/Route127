import { ServiceBusClient } from "@azure/service-bus";

const connectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

// docs:start
class PlainWebSocket extends WebSocket {
  constructor(url, protocols) {
    super(url.replace(/^wss:/, "ws:"), protocols);
  }
}

const client = new ServiceBusClient(connectionString, { webSocketOptions: { webSocket: PlainWebSocket } });
// docs:end

await client.createSender("queue.1").sendMessages({ body: "Hello from JavaScript" });

const receiver = client.createReceiver("queue.1");
for (const message of await receiver.receiveMessages(1, { maxWaitTimeInMs: 300_000 })) {
  console.log(`Received: ${message.body}`);
  await receiver.completeMessage(message);
}

await client.close();
