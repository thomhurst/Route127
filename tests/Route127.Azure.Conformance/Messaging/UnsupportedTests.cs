using System.Transactions;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// Features that Route127 does not have yet fail with a clear error and are not ignored. The issue that adds a feature
/// removes its test.
/// </summary>
/// <remarks>
/// The SDK turns <c>amqp:not-implemented</c> into a <see cref="NotSupportedException"/>:
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs
/// </remarks>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class UnsupportedTests(Route127Session broker)
{
    // https://github.com/thomhurst/Route127/issues/172
    [Test]
    public async Task Scheduled_message_on_a_topic(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["topic"]);
        var time = DateTimeOffset.UtcNow.AddHours(1);

        await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage { ScheduledEnqueueTime = time }, ct))
            .Throws<NotSupportedException>();
        await Assert.That(async () => await sender.ScheduleMessageAsync(new ServiceBusMessage(), time, ct)).Throws<NotSupportedException>();
        await Assert.That(async () => await sender.CancelScheduledMessageAsync(1, ct)).Throws<NotSupportedException>();
    }

    // https://github.com/thomhurst/Route127/issues/35
    [Test]
    public async Task Transaction(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var transaction = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);

        await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(), ct)).Throws<NotSupportedException>();
    }
}
