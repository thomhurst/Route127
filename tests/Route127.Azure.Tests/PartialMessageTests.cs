using System.Net;
using Azure.Messaging.ServiceBus;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;

namespace Route127.Azure.Tests;

/// <summary>Messages of several frames and the memory budget.</summary>
/// <remarks>
/// The .NET SDK sends the messages that fill the budget. The refused one consists of raw frames, because the SDK can report a
/// refused message as sent: https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
/// </remarks>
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

        using var transport = await TcpTransport.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.AmqpPort), cancellationToken);
        var raw = transport.CreateClient();
        await raw.BeginAsync();
        await raw.AttachSenderAsync();
        await raw.SendAsync(CreateTransfers(deliveryId: 0));
        await Assert.That((await raw.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo("com.microsoft:server-busy");
        await Assert.That(memory.RefusalCount).IsEqualTo(1);

        await using var receiver = client.CreateReceiver("queue");
        await ReceiveAsync(4);

        // The link of the refused message still works.
        await raw.SendAsync(CreateTransfers(deliveryId: 1));
        await Assert.That((await raw.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await ReceiveAsync(1);
        await Assert.That(memory.UsedInBytes).IsEqualTo(before);

        async Task ReceiveAsync(int count)
        {
            for (var i = 0; i < count; i++)
            {
                await receiver.CompleteMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken), cancellationToken);
            }
        }
    }

    /// <summary>Creates the frames of one message. Like those of the SDK, they have less than 64 KB.</summary>
    private static byte[][] CreateTransfers(uint deliveryId)
    {
        var parts = Frames.Message(new byte[MessageSize]).Chunk(60 * 1024).ToArray();
        return
        [
            .. parts.Select((part, i) => i == 0
                ? Frames.Transfer(0, deliveryId, $"{deliveryId}", part, more: true)
                : Frames.Transfer(0, null, null, part, more: i < parts.Length - 1)),
        ];
    }
}
