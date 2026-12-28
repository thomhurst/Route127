// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs
//   (SendConnStringWithSharedKey, CannotSendLargerThanMaximumSize, SendNonSessionMessageToSessionfulEntityShouldThrow,
//   CancellingSendDoesNotBlockSubsequentSends)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Amqp.ProtocolTests;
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

    // The original ends after the exception. This also checks that the sender still works.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L151-L164
    [Test]
    public async Task CannotSendLargerThanMaximumSize(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        using var batch = await sender.CreateMessageBatchAsync(ct);
        var message = new ServiceBusMessage(new byte[batch.MaxSizeInBytes + 10]);

        var exception = await Assert.That(async () => await sender.SendMessageAsync(message, ct)).Throws<ServiceBusException>();

        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageSizeExceeded);
        await sender.SendMessageAsync(new ServiceBusMessage(), ct);
    }

    // The original expects an InvalidOperationException. But the SDK can report a refused message as sent, so raw frames check the
    // answer of the server: https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
    // This also checks that the sender still works, and that no refused message was stored.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L385-L396
    [Test]
    public async Task SendNonSessionMessageToSessionfulEntityShouldThrow(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);

        using var transport = await FirstBytes.ConnectAsync(broker.AmqpEndPoint, (byte[])[.. Frames.AmqpHeader, .. Frames.Open()], ct);
        var raw = transport.CreateClient();
        await raw.BeginAfterOpenAsync();
        await raw.AttachSenderAsync(attach: Frames.AttachSender(0, address: scope["queue"]));

        await raw.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("raw")));

        // The SDK turns this condition into an InvalidOperationException:
        // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs
        var refusal = (await raw.ExpectAsync<Disposition>()).Error;
        await Assert.That(refusal?.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(refusal!.Description!).Contains("TrackingId:");
        try
        {
            await sender.SendMessageAsync(new ServiceBusMessage(), ct);
        }
        catch (InvalidOperationException exception)
        {
            await Assert.That(exception.Message).Contains("TrackingId:");
        }

        await sender.SendMessageAsync(new ServiceBusMessage { SessionId = "session" }, ct);
        var runtime = (await broker.CreateAdministrationClient().GetQueueRuntimePropertiesAsync(scope["queue"], ct)).Value;
        await Assert.That(runtime.TotalMessageCount).IsEqualTo(1);
    }

    // The original cancels one send of 300 messages. This repeats the send, in case the first one is fast enough. The original also
    // measures the send after it. Here the test hangs when that send is blocked.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L544-L561
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task CancellingSendDoesNotBlockSubsequentSends(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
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

        await sender.SendMessageAsync(new ServiceBusMessage(), ct);
    }
}
