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
    // https://github.com/thomhurst/Route127/issues/18
    [Test]
    public async Task Peek(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();

        await Assert.That(async () => await client.CreateReceiver(scope["queue"]).PeekMessageAsync(cancellationToken: ct)).Throws<NotSupportedException>();
    }

    // https://github.com/thomhurst/Route127/issues/17
    [Test]
    public async Task Batch(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        ServiceBusMessage[] messages = [new("1"), new("2")];

        await Assert.That(async () => await client.CreateSender(scope["queue"]).SendMessagesAsync(messages, ct)).Throws<NotSupportedException>();
    }

    // https://github.com/thomhurst/Route127/issues/28
    [Test]
    public async Task Scheduled_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var message = new ServiceBusMessage { ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddHours(1) };

        await Assert.That(async () => await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct)).Throws<NotSupportedException>();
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

    [Test]
    public async Task Session(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();

        await Assert.That(async () => await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct)).Throws<NotSupportedException>();
    }
}
