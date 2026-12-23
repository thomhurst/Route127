// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs
//   (CanSendAMessageBatch, SendingEmptyBatchDoesNotThrow, CanSendAnEmptyBodyMessageBatch, CannotSendLargerThanMaximumSize,
//   TryAddReturnsFalseIfSizeExceed, CreateBatchThrowsIfTheEntityDoesNotExist)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/ServiceBusMessageBatchLiveTests.cs (CanSendLargeMessageBatch)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/sender_test.go (Test_Sender_SendBatchOfTwo)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_message_batch)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Core.Amqp;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

// Most originals only send. These also check what arrives.
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class BatchTests(Route127Session broker)
{
    private static readonly ServiceBusReceiverOptions ReceiveAndDelete = new() { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete };

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L111-L123
    [Test]
    public async Task CanSendAMessageBatch(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        ServiceBusMessage[] sent = [new("1") { MessageId = "a" }, new("2") { MessageId = "b" }, new("3") { MessageId = "c" }];
        foreach (var message in sent)
        {
            await Assert.That(batch.TryAddMessage(message)).IsTrue();
        }

        await sender.SendMessagesAsync(batch, ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(3, ct);
        await MessagingExtensions.AssertSameAsync(received, sent);
        await Assert.That(received.Select(message => message.SequenceNumber)).IsEquivalentTo([1L, 2L, 3L]);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L125-L135
    [Test]
    public async Task SendingEmptyBatchDoesNotThrow(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);

        await sender.SendMessagesAsync(batch, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L137-L149
    [Test]
    public async Task CanSendAnEmptyBodyMessageBatch(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        batch.TryAddMessage(new ServiceBusMessage(Array.Empty<byte>()));

        await sender.SendMessagesAsync(batch, ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.Body.ToMemory().Length).IsEqualTo(0);
    }

    // The client checks the size, with the limit from the attach. MessageSizeTests in Route127.Azure.Tests checks the server.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L151-L164
    [Test]
    public async Task CannotSendLargerThanMaximumSize(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        await Assert.That(batch.MaxSizeInBytes).IsEqualTo(262_144);

        var message = new ServiceBusMessage(new byte[batch.MaxSizeInBytes + 10]);
        var exception = await Assert.That(async () => await sender.SendMessageAsync(message, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L166-L186
    [Test]
    public async Task TryAddReturnsFalseIfSizeExceed(CancellationToken ct)
    {
        const int Padding = 500;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        var size = (int)batch.MaxSizeInBytes - Padding;

        await Assert.That(batch.TryAddMessage(new ServiceBusMessage(new byte[size]))).IsTrue();
        await Assert.That(batch.TryAddMessage(new ServiceBusMessage(new byte[Padding + 1]))).IsFalse();
        await sender.SendMessagesAsync(batch, ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.Body.ToMemory().Length).IsEqualTo(size);
    }

    // The original also uses partitions, and repeats the test with tracing.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/ServiceBusMessageBatchLiveTests.cs#L14-L70
    [Test]
    public async Task CanSendLargeMessageBatch(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        await using var receiver = await client.AcceptSessionAsync(
            scope["queue"], "sessionId", new ServiceBusSessionReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete }, ct);

        // The original clears the batch and fills it again, with a method that is not public.
        for (var round = 0; round < 2; round++)
        {
            using var batch = await sender.CreateMessageBatchAsync(ct);
            while (batch.Count < 4500 && batch.TryAddMessage(new ServiceBusMessage(new byte[50])
            {
                MessageId = "new message ID that takes up some space",
                SessionId = "sessionId",
                PartitionKey = "sessionId",
                ApplicationProperties = { ["key"] = "value" },
            }))
            {
            }

            // The batch is full: less than one message fits in the rest.
            await Assert.That(batch.MaxSizeInBytes - batch.SizeInBytes).IsLessThan(250);
            await sender.SendMessagesAsync(batch, ct);

            var received = await receiver.ReceiveManyAsync(batch.Count, ct);
            await Assert.That(received.All(message => message.PartitionKey == "sessionId" && message.Body.ToMemory().Length == 50)).IsTrue();
        }
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L448-L458
    [Test]
    public async Task CreateBatchThrowsIfTheEntityDoesNotExist(CancellationToken ct)
    {
        await using var client = broker.CreateClient();

        var exception = await Assert.That(async () => await client.CreateSender("FakeEntity").CreateMessageBatchAsync(ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessagingEntityNotFound);
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_queues.py#L1995-L2052
    [Test]
    public async Task Every_message_of_a_batch_keeps_its_order_and_properties(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var messages = Enumerable.Range(0, 5).Select(i => new ServiceBusMessage($"ServiceBusMessage no. {i}")
        {
            ApplicationProperties = { ["key"] = $"value {i}" },
            Subject = $"label {i}",
            ContentType = "application/text",
            CorrelationId = $"cid {i}",
            MessageId = $"{i}",
            PartitionKey = $"partition {i}",
            To = "to",
            ReplyTo = "reply_to",
            TimeToLive = TimeSpan.FromSeconds(60),
        });

        await client.CreateSender(scope["queue"]).SendMessagesAsync(messages, ct);

        await using var receiver = client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 5 });
        var received = await receiver.ReceiveManyAsync(5, ct);
        for (var i = 0; i < 5; i++)
        {
            var message = received[i];
            await Assert.That(message.Body.ToString()).IsEqualTo($"ServiceBusMessage no. {i}");
            await Assert.That(message.DeliveryCount).IsEqualTo(1);
            await Assert.That(message.ApplicationProperties["key"]).IsEqualTo($"value {i}");
            await Assert.That(message.Subject).IsEqualTo($"label {i}");
            await Assert.That(message.ContentType).IsEqualTo("application/text");
            await Assert.That(message.CorrelationId).IsEqualTo($"cid {i}");
            await Assert.That(message.MessageId).IsEqualTo($"{i}");
            await Assert.That(message.PartitionKey).IsEqualTo($"partition {i}");
            await Assert.That(message.To).IsEqualTo("to");
            await Assert.That(message.ReplyTo).IsEqualTo("reply_to");
            await Assert.That(message.SequenceNumber).IsEqualTo(i + 1);
            await Assert.That(message.EnqueuedTime).IsGreaterThan(DateTimeOffset.UnixEpoch);
            await Assert.That(message.ExpiresAt).IsEqualTo(message.EnqueuedTime.AddSeconds(60));
            await receiver.CompleteMessageAsync(message, ct);
        }
    }

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/sender_test.go#L55-L96
    [Test]
    public async Task SendBatchOfTwo(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        var annotated = new ServiceBusMessage();
        annotated.GetRawAmqpMessage().Body = AmqpMessageBody.FromData([BinaryData.FromString("[1] message in batch").ToMemory()]);
        batch.TryAddMessage(new ServiceBusMessage("[0] message in batch"));
        batch.TryAddMessage(annotated);

        await sender.SendMessagesAsync(batch, ct);

        var received = await client.CreateReceiver(scope["queue"], ReceiveAndDelete).ReceiveManyAsync(2, ct);
        await Assert.That(received.Select(message => message.Body.ToString())).IsEquivalentTo(["[0] message in batch", "[1] message in batch"]);
    }
}
