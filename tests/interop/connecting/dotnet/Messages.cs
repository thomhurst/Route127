using Azure.Messaging.ServiceBus;

const string ConnectionString = "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

await using var client = new ServiceBusClient(ConnectionString);

await using var sender = client.CreateSender("queue.1");
await sender.SendMessageAsync(new ServiceBusMessage("Hello from .NET"));

await using var receiver = client.CreateReceiver("queue.1");
var message = await receiver.ReceiveMessageAsync();
Console.WriteLine($"Received: {message.Body}");
await receiver.CompleteMessageAsync(message);
