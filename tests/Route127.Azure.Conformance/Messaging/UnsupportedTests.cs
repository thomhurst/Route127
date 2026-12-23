using System.Transactions;
using Azure.Messaging.ServiceBus;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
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
    // https://github.com/thomhurst/Route127/issues/49
    [Test]
    public async Task Deleting_the_messages_of_one_session(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage { SessionId = "session" }, ct);
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);

        await Assert.That(async () => await receiver.DeleteBatchAsync(1, DateTimeOffset.UtcNow.AddHours(1), ct)).Throws<NotSupportedException>();
        await Assert.That(await receiver.PeekMessageAsync(cancellationToken: ct)).IsNotNull();
    }

    // The SDK opens a link to the transaction coordinator before it sends. The server refuses that link, which the SDK cannot miss.
    // https://github.com/thomhurst/Route127/issues/35
    [Test]
    public async Task Transaction(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var transaction = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);

        var refusal = await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(), ct)).Throws<NotSupportedException>();
        await Assert.That(refusal!.Message).Contains("Transactions are not supported yet.");
    }

    // Raw frames, because the SDK never sends the message without a coordinator.
    // https://github.com/thomhurst/Route127/issues/35
    [Test]
    public async Task Message_in_a_transaction(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        using var transport = await TcpTransport.ConnectAsync(broker.AmqpEndPoint, ct);
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.AttachSenderAsync(attach: Frames.AttachSender(0, address: scope["queue"]));

        await client.SendAsync(CreateTransfer());

        await Assert.That((await client.ExpectAsync<Disposition>()).Error?.Condition).IsEqualTo("amqp:not-implemented");

        static byte[] CreateTransfer()
        {
            Span<byte> buffer = stackalloc byte[64];
            var state = new AmqpWriter(buffer);
            new AmqpTransactionalState { TransactionId = "1"u8 }.WriteTo(ref state);
            var transfer = new AmqpTransfer { Handle = 0, DeliveryId = 0, DeliveryTag = "t"u8, State = buffer[..(int)state.BytesWritten] };
            return Frames.Encode(transfer, payload: Frames.Message("raw"));
        }
    }
}
