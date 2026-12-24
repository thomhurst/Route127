import { ServiceBusClient } from "@azure/service-bus";

const client = new ServiceBusClient(process.env.SERVICEBUS_CONNECTION_STRING);
const sender = client.createSender("queue.1");
await sender.sendMessages({ body: "hello", messageId: "1", applicationProperties: { number: 1 } });
await sender.close();
const receiver = client.createReceiver("queue.1");
const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 300_000 });
await receiver.completeMessage(message);
await receiver.close();
await client.close();
