using Azure.Messaging.ServiceBus;
using Route127.Azure.Broker;

namespace Route127.Azure.Tests;

/// <summary>What a real client sees when an entity changes while it is in use.</summary>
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
        server.Broker.Namespace.DeleteQueue("queue");

        // The first send uses the open link, and the second one needs a new link.
        await AssertFailsAsync(sender, ServiceBusFailureReason.MessagingEntityNotFound, cancellationToken);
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
        var queue = server.Broker.Namespace.GetQueue("queue")!;
        server.Broker.Namespace.UpdateQueue(queue with { Status = "SendDisabled" });

        await AssertFailsAsync(sender, ServiceBusFailureReason.MessagingEntityDisabled, cancellationToken);
        await AssertFailsAsync(sender, ServiceBusFailureReason.MessagingEntityDisabled, cancellationToken);

        server.Broker.Namespace.UpdateQueue(queue with { Status = "Active" });
        await sender.SendMessageAsync(new ServiceBusMessage(), cancellationToken);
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
