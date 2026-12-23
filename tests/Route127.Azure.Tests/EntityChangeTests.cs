using System.Net;
using Azure.Messaging.ServiceBus;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
using Route127.Azure.Broker;

namespace Route127.Azure.Tests;

/// <summary>What a real client sees when an entity changes while it is in use.</summary>
/// <remarks>
/// The SDK can report a message as sent that the server refused on an open link, so raw frames check that answer. It cannot miss
/// that the server refuses a new link.
/// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
/// </remarks>
public class EntityChangeTests
{
    private const string ConfigJson = """
        { "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue", "Properties": {} }] }] } }
        """;

    [Test]
    [Timeout(60_000)]
    public async Task A_sender_fails_while_its_queue_is_gone_and_works_with_a_new_queue(CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson }, cancellationToken);
        await using var client = CreateClient(server.AmqpPort);
        var sender = client.CreateSender("queue");
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
        using var transport = await ConnectAsync(server.AmqpPort, cancellationToken);
        var raw = await OpenSenderAsync(transport);
        server.Broker.Namespace.DeleteQueue("queue");

        // The first send uses the open link, and the second one needs a new link.
        await AssertRefusedAsync(raw, "amqp:not-found");
        await SendRefusedAsync(sender, ServiceBusFailureReason.MessagingEntityNotFound, cancellationToken);
        await AssertFailsAsync(sender, ServiceBusFailureReason.MessagingEntityNotFound, cancellationToken);

        server.Broker.Namespace.CreateQueue(new QueueDescription("queue"));
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
    }

    [Test]
    [Timeout(60_000)]
    public async Task A_sender_fails_while_its_queue_is_disabled(CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson }, cancellationToken);
        await using var client = CreateClient(server.AmqpPort);
        var sender = client.CreateSender("queue");
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
        using var transport = await ConnectAsync(server.AmqpPort, cancellationToken);
        var raw = await OpenSenderAsync(transport);
        var queue = server.Broker.Namespace.GetQueue("queue")!;
        server.Broker.Namespace.UpdateQueue(queue with { Status = "SendDisabled" });

        await AssertRefusedAsync(raw, "com.microsoft:entity-disabled");
        await SendRefusedAsync(sender, ServiceBusFailureReason.MessagingEntityDisabled, cancellationToken);
        await AssertFailsAsync(sender, ServiceBusFailureReason.MessagingEntityDisabled, cancellationToken);

        server.Broker.Namespace.UpdateQueue(queue with { Status = "Active" });
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);

        // The first message and the last one.
        server.Broker.TryGetEntity("queue", out var entity);
        await Assert.That(entity!.Peek(0, sessionId: null, new OutgoingDelivery[5]).Value).IsEqualTo(2);
    }

    private static Task<TcpTransport> ConnectAsync(int port, CancellationToken cancellationToken) =>
        TcpTransport.ConnectAsync(new IPEndPoint(IPAddress.Loopback, port), cancellationToken);

    /// <summary>Opens a link to the queue, whose handle is 0.</summary>
    private static async Task<ProtocolClient> OpenSenderAsync(TcpTransport transport)
    {
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.AttachSenderAsync();
        return client;
    }

    /// <summary>Sends on the open link, and checks that the server rejects the message and ends the link.</summary>
    private static async Task AssertRefusedAsync(ProtocolClient client, string condition)
    {
        await client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("raw")));

        await Assert.That((await client.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo(condition);
        await Assert.That((await client.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo(condition);
    }

    /// <summary>Sends on the open link, which the server then ends. When the send fails, it must be for this reason.</summary>
    private static async Task SendRefusedAsync(ServiceBusSender sender, ServiceBusFailureReason reason, CancellationToken cancellationToken)
    {
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
        }
        catch (ServiceBusException exception) when (exception.Reason == reason && !exception.IsTransient)
        {
        }
    }

    private static async Task AssertFailsAsync(ServiceBusSender sender, ServiceBusFailureReason reason, CancellationToken cancellationToken)
    {
        var exception = await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken))
            .Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(reason);
        await Assert.That(exception.IsTransient).IsFalse();
    }

    private static ServiceBusClient CreateClient(int port) => new(
        $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");
}
