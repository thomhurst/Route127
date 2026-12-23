// Sends, receives and completes a message over a secure WebSocket, and over AMQP with TLS.
import assert from "node:assert/strict";
import { ServiceBusClient } from "@azure/service-bus";

const queue = "queue.1";
// Only ends a run that hangs.
const waitInMs = 300_000;
const connectionString = process.env.SERVICEBUS_CONNECTION_STRING;

const transports = {
  // Node.js has had a WebSocket client of its own since version 22.
  websocket: { webSocketOptions: { webSocket: WebSocket } },
  amqp: {},
};

for (const [name, options] of Object.entries(transports)) {
  const client = new ServiceBusClient(connectionString, { ...options, retryOptions: { maxRetries: 0, timeoutInMs: waitInMs } });
  try {
    const sender = client.createSender(queue);
    // An id, because of https://github.com/thomhurst/Route127/issues/206.
    await sender.sendMessages({ body: name, messageId: name });

    const receiver = client.createReceiver(queue);
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: waitInMs });
    assert.equal(message?.body, name);
    await receiver.completeMessage(message);
    assert.equal((await receiver.peekMessages(1)).length, 0);
  } finally {
    await client.close();
  }
  console.log(`passed: ${name}`);
}
