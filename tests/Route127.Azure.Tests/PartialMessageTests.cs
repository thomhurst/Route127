using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Tests;

/// <summary>Messages of several frames and the memory budget, with the .NET SDK, whose frames have at most 64 KB.</summary>
public class PartialMessageTests
{
    private const int MessageSize = 200 * 1024;

    private const string ConfigJson = """
        { "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue", "Properties": {} }] }] } }
        """;

    [Test]
    [Timeout(60_000)]
    public async Task Large_messages_are_refused_as_busy_and_give_all_memory_back(CancellationToken cancellationToken)
    {
        // Room for four messages. A fifth fits only in part.
        await using var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { ConfigJson = ConfigJson, MemoryBudgetInBytes = 900 * 1024 }, cancellationToken);
        var memory = ((Broker.Broker)server.Broker).Memory;
        var before = memory.UsedInBytes;
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://localhost:{server.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0 } });
        await using var sender = client.CreateSender("queue");
        for (var i = 0; i < 4; i++)
        {
            await sender.SendMessageAsync(new ServiceBusMessage(new byte[MessageSize]), cancellationToken);
        }

        var refusal = await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(new byte[MessageSize]), cancellationToken))
            .Throws<ServiceBusException>();
        await Assert.That(refusal!.Reason).IsEqualTo(ServiceBusFailureReason.ServiceBusy);
        await Assert.That(memory.RefusalCount).IsEqualTo(1);

        // The same connection still works.
        await using var receiver = client.CreateReceiver("queue");
        for (var i = 0; i < 4; i++)
        {
            await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken), cancellationToken);
        }

        await Assert.That(memory.UsedInBytes).IsEqualTo(before);
    }
}
