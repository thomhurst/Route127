#:package Azure.Messaging.ServiceBus@7.21.0
using Azure.Messaging.ServiceBus;

await using var client = new ServiceBusClient(Environment.GetEnvironmentVariable("SERVICEBUS_CONNECTION_STRING"));
await using (var sender = client.CreateSender("queue.1"))
{
    await sender.SendMessageAsync(new ServiceBusMessage("hello") { MessageId = "1", ApplicationProperties = { ["number"] = 1 } });
}

await using var receiver = client.CreateReceiver("queue.1");
var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10));
await receiver.CompleteMessageAsync(message);
