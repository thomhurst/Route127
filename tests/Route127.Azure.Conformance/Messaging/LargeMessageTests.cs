using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>Messages above 1 MB, which only the Premium tier has. No SDK test sends one.</summary>
/// <remarks>
/// The rules: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-premium-messaging#large-messages-support
/// </remarks>
[NotInParallel(PremiumSession.Key)]
[ClassDataSource<PremiumSession>(Shared = SharedType.PerTestSession)]
[Timeout(HangingTest.Limit)]
public sealed class LargeMessageTests(PremiumSession broker)
{
    private const int Megabyte = 1024 * 1024;

    /// <summary>The largest body that fits with some properties: the limit of 100 MB is for the whole message.</summary>
    private const int LargestBody = (100 * Megabyte) - 1024;

    /// <summary>For the tests in which only the way of a large message matters.</summary>
    private const int LargeBody = 10 * Megabyte;

    private const uint BatchFormat = 0x80013700;

    [Test]
    [Arguments(ServiceBusReceiveMode.PeekLock)]
    [Arguments(ServiceBusReceiveMode.ReceiveAndDelete)]
    public async Task A_message_of_100_MB_is_received_unchanged(ServiceBusReceiveMode mode, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var sender = client.CreateSender(scope["large"]);
        await using var receiver = client.CreateReceiver(scope["large"], new ServiceBusReceiverOptions { ReceiveMode = mode });
        var body = CreateBody(LargestBody);

        await sender.SendMessageAsync(CreateMessage(body), ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await AssertSameAsync(message, body);
        if (mode == ServiceBusReceiveMode.PeekLock)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    [Test]
    public async Task Small_messages_arrive_on_the_connection_that_receives_a_message_of_100_MB(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var smallSender = client.CreateSender(scope["small"]);
        await using var smallReceiver = client.CreateReceiver(scope["small"]);
        await using var largeReceiver = client.CreateReceiver(scope["large"]);
        var body = CreateBody(LargestBody);
        await client.CreateSender(scope["large"]).SendMessageAsync(CreateMessage(body), ct);

        var receiving = largeReceiver.ReceiveMessageAsync(cancellationToken: ct);
        for (var i = 0; i < 10 || !receiving.IsCompleted; i++)
        {
            await smallSender.SendMessageAsync(new ServiceBusMessage($"small {i}"), ct);
            var small = await smallReceiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That(small.Body.ToString()).IsEqualTo($"small {i}");
            await smallReceiver.CompleteMessageAsync(small, ct);
        }

        var large = await receiving;
        await AssertSameAsync(large, body);
        await largeReceiver.CompleteMessageAsync(large, ct);
    }

    [Test]
    public async Task A_large_message_can_be_peeked_abandoned_deferred_and_dead_lettered(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var receiver = client.CreateReceiver(scope["large"]);
        await using var deadLetters = client.CreateReceiver(scope["large"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var body = CreateBody(LargeBody);
        await client.CreateSender(scope["large"]).SendMessageAsync(CreateMessage(body), ct);

        await AssertSameAsync(await receiver.PeekMessageAsync(cancellationToken: ct), body);

        await receiver.AbandonMessageAsync(
            await receiver.ReceiveMessageAsync(cancellationToken: ct), new Dictionary<string, object> { ["step"] = "abandoned" }, ct);
        var again = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await AssertSameAsync(again, body);
        await Assert.That((again.DeliveryCount, again.ApplicationProperties["step"])).IsEqualTo((2, (object)"abandoned"));

        await receiver.DeferMessageAsync(again, cancellationToken: ct);
        var deferred = await receiver.ReceiveDeferredMessageAsync(again.SequenceNumber, ct);
        await AssertSameAsync(deferred, body);

        await receiver.DeadLetterMessageAsync(deferred, "reason", "description", ct);
        var dead = await deadLetters.ReceiveMessageAsync(cancellationToken: ct);
        await AssertSameAsync(dead, body);
        await Assert.That((dead.DeadLetterReason, dead.DeadLetterErrorDescription)).IsEqualTo(("reason", "description"));
        await deadLetters.CompleteMessageAsync(dead, ct);
        await Assert.That(await deadLetters.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The documentation of large messages does not mention scheduled ones.
    [Test]
    [Category("Unconfirmed")]
    public async Task A_large_message_can_be_scheduled(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var sender = client.CreateSender(scope["large"]);
        await using var receiver = client.CreateReceiver(scope["large"]);
        var body = CreateBody(LargeBody);

        var cancelled = await sender.ScheduleMessageAsync(CreateMessage(body), DateTimeOffset.UtcNow.AddHours(1), ct);
        var peeked = await receiver.PeekMessageAsync(cancelled, ct);
        await Assert.That(peeked.State).IsEqualTo(ServiceBusMessageState.Scheduled);
        await AssertSameAsync(peeked, body);
        await sender.CancelScheduledMessageAsync(cancelled, ct);
        await Assert.That(await receiver.PeekMessageAsync(cancelled, ct)).IsNull();

        await sender.ScheduleMessageAsync(CreateMessage(body), DateTimeOffset.UtcNow.AddSeconds(1), ct);
        await AssertSameAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), body);
    }

    [Test]
    public async Task A_large_message_is_forwarded_through_a_topic(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageForwarding, ct);
        await using var client = CreateClient();
        await using var receiver = client.CreateReceiver(scope["target"]);
        var body = CreateBody(LargeBody);

        await client.CreateSender(scope["source"]).SendMessageAsync(CreateMessage(body), ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await AssertSameAsync(message, body);
        await receiver.CompleteMessageAsync(message, ct);
    }

    // "a large message (size > 1 MB) sent to a queue is counted twice", and in a topic once more than it has subscriptions:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task A_large_message_counts_twice_towards_the_size_of_a_queue(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await client.CreateSender(scope["large"]).SendMessageAsync(CreateMessage(CreateBody(LargeBody)), ct);
        await client.CreateSender(scope["small"]).SendMessageAsync(CreateMessage(CreateBody(Megabyte / 2)), ct);
        var admin = broker.CreateAdministrationClient();

        QueueRuntimeProperties large = await admin.GetQueueRuntimePropertiesAsync(scope["large"], ct);
        QueueRuntimeProperties small = await admin.GetQueueRuntimePropertiesAsync(scope["small"], ct);

        await Assert.That(large.SizeInBytes).IsBetween(2 * LargeBody, (2 * LargeBody) + 2048);
        await Assert.That(small.SizeInBytes).IsBetween(Megabyte / 2, (Megabyte / 2) + 1024);
    }

    // "The maximum message size limit applies only to sends": the same page.
    [Test]
    public async Task A_stored_message_is_received_after_the_limit_of_its_queue_was_lowered(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        var body = CreateBody(LargeBody);
        await client.CreateSender(scope["large"]).SendMessageAsync(CreateMessage(body), ct);
        var admin = broker.CreateAdministrationClient();
        QueueProperties queue = await admin.GetQueueAsync(scope["large"], ct);
        queue.MaxMessageSizeInKilobytes = 1024;
        await admin.UpdateQueueAsync(queue, ct);

        await using var late = CreateClient();
        await using var receiver = late.CreateReceiver(scope["large"]);
        var refused = await Assert.That(async () => await late.CreateSender(scope["large"]).SendMessageAsync(CreateMessage(body), ct))
            .Throws<ServiceBusException>();

        await Assert.That(refused!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
        await AssertSameAsync(await receiver.PeekMessageAsync(cancellationToken: ct), body);
        await AssertSameAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), body);
    }

    [Test]
    public async Task A_message_above_the_limit_is_refused_and_the_sender_still_works(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var sender = client.CreateSender(scope["large"]);

        var refused = await Assert.That(async () => await sender.SendMessageAsync(new ServiceBusMessage(new byte[(100 * Megabyte) + 1]), ct))
            .Throws<ServiceBusException>();
        await sender.SendMessageAsync(new ServiceBusMessage("fits"), ct);

        await Assert.That(refused!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
        var message = await client.CreateReceiver(scope["large"]).ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(message.Body.ToString()).IsEqualTo("fits");
    }

    // The SDK takes the limit from the property com.microsoft:max-message-batch-size of the link:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs#L658-L672
    [Test]
    public async Task A_full_batch_has_1_MB_although_a_message_can_have_100(CancellationToken ct)
    {
        const int Body = 100_000;
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        await using var client = CreateClient();
        await using var sender = client.CreateSender(scope["large"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);

        while (batch.TryAddMessage(new ServiceBusMessage(new byte[Body])))
        {
        }

        await Assert.That(batch.MaxSizeInBytes).IsEqualTo(Megabyte);
        await Assert.That(batch.Count).IsEqualTo(Megabyte / Body);
        await sender.SendMessagesAsync(batch, ct);
        await using var receiver = client.CreateReceiver(scope["large"]);
        await Assert.That((await receiver.ReceiveManyAsync(batch.Count, ct)).All(message => message.Body.ToMemory().Length == Body)).IsTrue();
    }

    // Raw frames, because the SDK checks both sizes itself. The condition is the one that it turns into MessageSizeExceeded:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs
    [Test]
    [Arguments(BatchFormat, Megabyte)]
    [Arguments(0u, 100 * Megabyte)]
    [Category("Unconfirmed")]
    public async Task The_server_refuses_a_batch_above_1_MB_and_a_message_above_100_MB_and_keeps_the_link(
        uint format, int limit, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LargeMessageQueues, ct);
        using var transport = await TcpTransport.ConnectAsync(broker.AmqpEndPoint, ct);
        var client = transport.CreateClient();
        await client.BeginAsync();
        var (attach, _) = await client.AttachSenderAsync(attach: Frames.AttachSender(0, address: scope["large"]));
        await Assert.That(attach.MaxMessageSize).IsEqualTo(100ul * Megabyte);

        await SendAsync(0, CreatePayload(limit + 1));
        var refused = await client.SkipToAsync<Disposition>();
        await SendAsync(1, CreatePayload(Megabyte));
        var accepted = await client.SkipToAsync<Disposition>();

        await Assert.That((refused.First, refused.Error?.Condition)).IsEqualTo((0u, "amqp:link:message-size-exceeded"));
        await Assert.That((accepted.First, accepted.State)).IsEqualTo((1u, AmqpDescriptor.Accepted));
        await client.CloseAsync();

        // Each data section, and so each message of a batch, starts with 8 bytes.
        byte[] CreatePayload(int size) =>
            format == BatchFormat ? Frames.Message(Frames.Message(new byte[size - 16])) : Frames.Message(new byte[size - 8]);

        async Task SendAsync(uint id, byte[] payload)
        {
            const int PartLength = 60_000;
            for (var start = 0; start < payload.Length; start += PartLength)
            {
                var part = payload.AsMemory(start, Math.Min(PartLength, payload.Length - start));
                await client.SendAsync(Frames.Transfer(
                    0, start == 0 ? id : null, start == 0 ? $"t{id}" : null, part.Span, more: start + part.Length < payload.Length,
                    messageFormat: start == 0 ? format : null));
            }
        }
    }

    // Azure allows 100 MB in the Premium tier: https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions
    // Route127 does not, as docs/compatibility.md says.
    [Test]
    public async Task The_state_of_a_session_has_at_most_1_MB(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(
            new("large-sessions") { Queues = [new("queue") { RequiresSession = true, MaxMessageSizeInKilobytes = 102_400 }] }, ct);
        await using var client = CreateClient();
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);
        var state = CreateBody(Megabyte);

        await receiver.SetSessionStateAsync(new BinaryData(state), ct);
        var refused = await Assert.That(async () => await receiver.SetSessionStateAsync(new BinaryData(new byte[Megabyte + 1]), ct))
            .Throws<ServiceBusException>();

        await Assert.That(refused!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
        await Assert.That((await receiver.GetSessionStateAsync(ct)).ToMemory().Span.SequenceEqual(state)).IsTrue();
    }

    /// <summary>A large message can take long on a busy machine, so no try of the client ends before the test.</summary>
    private ServiceBusClient CreateClient() => broker.CreateClient(HangingTest.CreatePatientOptions());

    private static ServiceBusMessage CreateMessage(byte[] body) => new(body) { MessageId = "large", ApplicationProperties = { ["key"] = "value" } };

    /// <summary>The length of the pattern is a prime number, so a part that is lost, repeated or moved changes the bytes.</summary>
    private static byte[] CreateBody(int length)
    {
        var body = new byte[length];
        for (var i = 0; i < length; i++)
        {
            body[i] = (byte)(i % 251);
        }

        return body;
    }

    private static async Task AssertSameAsync(ServiceBusReceivedMessage message, byte[] body)
    {
        await Assert.That((message.MessageId, message.ApplicationProperties["key"])).IsEqualTo(("large", (object)"value"));
        await Assert.That(message.Body.ToMemory().Span.SequenceEqual(body)).IsTrue();
    }
}
