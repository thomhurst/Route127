// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs
//   (SendConnStringWithSharedKey, CancellingSendDoesNotBlockSubsequentSends)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Diagnostics;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SenderTests(Route127Session broker)
{
    // The original only sends. This also checks that the message arrives.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L16-L25
    [Test]
    public async Task SendConnStringWithSharedKey(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var message = new ServiceBusMessage("body")
        {
            MessageId = "id", Subject = "subject", ContentType = "text/plain", CorrelationId = "correlation",
            ApplicationProperties = { ["number"] = 5 },
        };

        await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);

        var received = await client.CreateReceiver(scope["queue"]).ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.Body.ToString()).IsEqualTo("body");
        await Assert.That(received.MessageId).IsEqualTo("id");
        await Assert.That(received.Subject).IsEqualTo("subject");
        await Assert.That(received.ContentType).IsEqualTo("text/plain");
        await Assert.That(received.CorrelationId).IsEqualTo("correlation");
        await Assert.That(received.ApplicationProperties["number"]).IsEqualTo(5);
        await Assert.That(received.SequenceNumber).IsEqualTo(1);
        await Assert.That(received.LockToken).IsNotEqualTo(Guid.Empty.ToString());
    }

    // The original cancels one send of 300 messages. This repeats the send, in case the first one is fast enough.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L544-L561
    [Test]
    public async Task CancellingSendDoesNotBlockSubsequentSends(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        ServiceBusMessage[] messages = [.. Enumerable.Range(0, 300).Select(_ => new ServiceBusMessage(new byte[100]))];
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cancellation.CancelAfter(TimeSpan.FromMilliseconds(20));

        await Assert.That(async () =>
        {
            while (true)
            {
                await sender.SendMessagesAsync(messages, cancellation.Token);
            }
        }).Throws<TaskCanceledException>();

        var watch = Stopwatch.StartNew();
        await sender.SendMessageAsync(new ServiceBusMessage(), ct);
        await Assert.That(watch.Elapsed).IsLessThan(TimeSpan.FromSeconds(5));
    }
}
