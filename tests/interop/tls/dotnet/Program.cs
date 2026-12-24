// Sends, receives and completes a message over a secure WebSocket. The client does not pass its certificate callback to this
// transport, so the machine must trust the certificate:
// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L1399-L1417
using Azure.Messaging.ServiceBus;

// Only ends a run that hangs.
var wait = TimeSpan.FromMinutes(5);
var connectionString = Environment.GetEnvironmentVariable("SERVICEBUS_CONNECTION_STRING")!;
await using var client = new ServiceBusClient(connectionString, new ServiceBusClientOptions
{
    TransportType = ServiceBusTransportType.AmqpWebSockets,
    // The client ignores the port of the connection string.
    CustomEndpointAddress = ServiceBusConnectionStringProperties.Parse(connectionString).Endpoint,
    RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = wait },
});

await client.CreateSender("queue.1").SendMessageAsync(new ServiceBusMessage("dotnet"));
var receiver = client.CreateReceiver("queue.1");
var message = await receiver.ReceiveMessageAsync(wait);
if (message?.Body.ToString() != "dotnet")
{
    throw new InvalidOperationException($"Received '{message?.Body}'.");
}

await receiver.CompleteMessageAsync(message);
if (await receiver.PeekMessageAsync() is not null)
{
    throw new InvalidOperationException("The queue is not empty.");
}

Console.WriteLine("passed: websocket");
