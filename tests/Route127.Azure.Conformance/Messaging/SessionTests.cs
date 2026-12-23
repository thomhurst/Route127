// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs
//   (PeekSession, LockSameSessionShouldThrow, CompleteMessages, AbandonMessages, DeadLetterMessages, DeferMessages,
//   RenewSessionLock, ReceiverThrowsAfterSessionLockLost, ClientThrowsSessionCannotBeLockedWhenSessionLocked,
//   SessionReceiverThrowsWhenUsingNonSessionEntity, GetAndSetSessionStateTest, CancelingDoesNotBlockSubsequentReceives,
//   OpenSessionIsNotClosedWhenAcceptNextSessionTimesOut, SessionOrderingIsGuaranteed)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs
//   (AcceptNextSessionRespectsCancellation, CanAcceptBlankSession)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs
//   (SendSessionMessageToNonSessionfulEntityShouldNotThrow, SendNonSessionMessageToSessionfulEntityShouldThrow)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/session_receiver_test.go (TestSessionReceiver_nonSessionReceiver)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Messaging;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SessionTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L341-L391
    [Test]
    [Arguments(1L, 10)]
    [Arguments(10_000L, 0)]
    public async Task PeekSession(long sequenceNumber, int expected, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope, "another", 1, ct);
        var sent = await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);

        var peeked = await receiver.PeekMessagesAsync(10, sequenceNumber, ct);

        await MessagingExtensions.AssertSameAsync(peeked, sent.Take(expected));
        await Assert.That(peeked.All(message => message.SessionId == "session")).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L393-L423
    [Test]
    public async Task LockSameSessionShouldThrow(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var other = CreateClientWithoutRetries(TimeSpan.FromSeconds(15));
        await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);

        await AssertReasonAsync(
            () => other.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct), ServiceBusFailureReason.SessionCannotBeLocked);
    }

    // The session stays free for the next receiver after the first one has closed. The original does not check that.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1117-L1148
    [Test]
    public async Task ClientThrowsSessionCannotBeLockedWhenSessionLocked(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = CreateClientWithoutRetries(TimeSpan.FromSeconds(15));
        var receiver = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);
        await using var another = await client.AcceptSessionAsync(scope["queue"], "session2", cancellationToken: ct);

        await AssertReasonAsync(
            () => client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct), ServiceBusFailureReason.SessionCannotBeLocked);

        await receiver.CloseAsync(ct);
        await using var next = await client.AcceptSessionAsync(scope["queue"], "session", cancellationToken: ct);
        await Assert.That(next.SessionId).IsEqualTo("session");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L722-L761
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CompleteMessages(bool useSpecificSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await AcceptAsync(client, scope, useSpecificSession ? "session" : null, ct);

        var received = await receiver.ReceiveManyAsync(10, ct);
        foreach (var message in received)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        await MessagingExtensions.AssertSameAsync(received, sent);
        await Assert.That(received.All(message => message.SessionId == "session")).IsTrue();
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L763-L819
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AbandonMessages(bool useSpecificSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await AcceptAsync(client, scope, useSpecificSession ? "session" : null, ct);

        var received = await receiver.ReceiveManyAsync(10, ct);
        await Assert.That(received.All(message => message.DeliveryCount == 1)).IsTrue();
        foreach (var message in received)
        {
            await receiver.AbandonMessageAsync(message, cancellationToken: ct);
        }

        await MessagingExtensions.AssertSameAsync(await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1, ct), sent);
        var again = await receiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(again, sent);
        await Assert.That(again.All(message => message.DeliveryCount == 2)).IsTrue();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L821-L886
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task DeadLetterMessages(bool useSpecificSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await AcceptAsync(client, scope, useSpecificSession ? "session" : null, ct);

        foreach (var message in await receiver.ReceiveManyAsync(10, ct))
        {
            await receiver.DeadLetterMessageAsync(message, "testReason", "testDescription", ct);
        }

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await using var deadLetterReceiver = client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter, PrefetchCount = 10 });
        var deadLettered = await deadLetterReceiver.ReceiveManyAsync(10, ct);
        await MessagingExtensions.AssertSameAsync(deadLettered, sent);
        foreach (var message in deadLettered)
        {
            await Assert.That((message.SessionId, message.DeadLetterReason, message.DeadLetterErrorDescription))
                .IsEqualTo(("session", "testReason", "testDescription"));
            await deadLetterReceiver.CompleteMessageAsync(message, ct);
        }

        await Assert.That(await deadLetterReceiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The original only compares the message ids.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L961-L1006
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task DeferMessages(bool useSpecificSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sent = await SendAsync(client, scope, "session", 10, ct);
        await using var receiver = await AcceptAsync(client, scope, useSpecificSession ? "session" : null, ct);

        var received = await receiver.ReceiveManyAsync(10, ct);
        foreach (var message in received)
        {
            await receiver.DeferMessageAsync(message, cancellationToken: ct);
        }

        var deferred = await receiver.ReceiveDeferredMessagesAsync(received.Select(message => message.SequenceNumber), ct);

        await MessagingExtensions.AssertSameAsync(deferred, sent);
        await Assert.That(deferred.All(message => (message.SessionId, message.State) == ("session", ServiceBusMessageState.Deferred))).IsTrue();
        foreach (var message in deferred)
        {
            await receiver.CompleteMessageAsync(message, ct);
        }

        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // The original waits 10 seconds before it renews the lock. The client here renews until the reported end has moved on. The
    // first renewal can report the same millisecond, because the server sends its end in whole milliseconds.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1008-L1056
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RenewSessionLock(bool isSessionSpecified, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope, "sessionId2", 1, ct);
        await SendAsync(client, scope, "sessionId1", 1, ct);
        await using var receiver = await AcceptAsync(client, scope, isSessionSpecified ? "sessionId1" : null, ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(message.SessionId).IsEqualTo(receiver.SessionId);
        if (isSessionSpecified)
        {
            await Assert.That(receiver.SessionId).IsEqualTo("sessionId1");
        }

        var lockedUntil = receiver.SessionLockedUntil;
        await Assert.That(lockedUntil).IsGreaterThan(DateTimeOffset.UtcNow);

        await Eventually.AssertAsync(
            async token =>
            {
                await receiver.RenewSessionLockAsync(token);
                return receiver.SessionLockedUntil;
            },
            end => end > lockedUntil,
            TimeSpan.FromSeconds(10),
            ct);

        await receiver.CompleteMessageAsync(message, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1058-L1115
    // The original expects SessionLockLost from every later operation. Since 7.21.0 the client disposes the receiver itself
    // when the link ends, and then throws ObjectDisposedException without asking the server:
    // https://github.com/Azure/azure-sdk-for-net/pull/62553
    // So later operations may throw either. SessionLinkTests of the protocol tests checks the error that the server sends.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ReceiverThrowsAfterSessionLockLost(bool isSessionSpecified, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockSessionQueue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope, "sessionId1", 3, ct);
        await SendAsync(client, scope, "sessionId2", 3, ct);
        await using var receiver = await AcceptAsync(client, scope, isSessionSpecified ? "sessionId1" : null, ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        // The server tells it without a request.
        await Eventually.AssertAsync(_ => Task.FromResult(receiver.IsClosed), isClosed => isClosed, TimeSpan.FromSeconds(30), ct);

        Func<Task>[] operations =
        [
            () => receiver.ReceiveMessageAsync(cancellationToken: ct),
            () => receiver.SetSessionStateAsync(null, ct),
            () => receiver.GetSessionStateAsync(ct),
            () => receiver.RenewSessionLockAsync(ct),
            () => receiver.CompleteMessageAsync(message, ct),
            () => receiver.AbandonMessageAsync(message, cancellationToken: ct),
            () => receiver.DeadLetterMessageAsync(message, cancellationToken: ct),
            () => receiver.DeferMessageAsync(message, cancellationToken: ct),
        ];
        foreach (var operation in operations)
        {
            var exception = await Assert.That(operation).Throws<Exception>();
            await Assert.That(exception is ObjectDisposedException or ServiceBusException { Reason: ServiceBusFailureReason.SessionLockLost })
                .IsTrue()
                .Because($"the operation threw {exception}");
        }
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1150-L1165
    [Test]
    public async Task SessionReceiverThrowsWhenUsingNonSessionEntity(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendMessageAsync(new ServiceBusMessage(), ct);

        await Assert.That(async () => await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct)).Throws<InvalidOperationException>();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1167-L1215
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task GetAndSetSessionStateTest(bool isSessionSpecified, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope, "session", 1, ct);
        await using var receiver = await AcceptAsync(client, scope, isSessionSpecified ? "session" : null, ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(await receiver.GetSessionStateAsync(ct)).IsNull();

        await receiver.SetSessionStateAsync(new BinaryData("Received Message From Session!"), ct);
        await Assert.That((await receiver.GetSessionStateAsync(ct)).ToString()).IsEqualTo("Received Message From Session!");

        await receiver.CompleteMessageAsync(message, ct);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
        await receiver.SetSessionStateAsync(new BinaryData("Completed Message On Session!"), ct);
        await Assert.That((await receiver.GetSessionStateAsync(ct)).ToString()).IsEqualTo("Completed Message On Session!");

        await receiver.SetSessionStateAsync(null, ct);
        await Assert.That(await receiver.GetSessionStateAsync(ct)).IsNull();
    }

    // .NET drains the link when a receive ends without a message. The original measures that neither call waits for its limit. Here
    // the test hangs when one does.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1383-L1410
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [Timeout(HangingTest.Limit)]
    public async Task CancelingDoesNotBlockSubsequentReceives(bool prefetch, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
        await using var receiver = await client.AcceptSessionAsync(
            scope["queue"], "session", new ServiceBusSessionReceiverOptions { PrefetchCount = prefetch ? 10 : 0 }, ct);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cancellation.CancelAfter(TimeSpan.FromMilliseconds(500));

        await Assert.That(async () => await receiver.ReceiveMessageAsync(HangingTest.ClientLimit, cancellation.Token)).Throws<TaskCanceledException>();
        await SendAsync(client, scope, "session", 1, ct);
        var message = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That(message.DeliveryCount).IsEqualTo(1);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1427-L1457
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OpenSessionIsNotClosedWhenAcceptNextSessionTimesOut(bool enableCrossEntityTransactions, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = CreateClientWithoutRetries(TimeSpan.FromSeconds(4), enableCrossEntityTransactions);
        await SendAsync(client, scope, "session", 1, ct);
        await using var receiver = await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct);

        await AssertReasonAsync(() => client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct), ServiceBusFailureReason.ServiceTimeout);

        await Assert.That(receiver.IsClosed).IsFalse();
        await Assert.That(await receiver.ReceiveMessageAsync(cancellationToken: ct)).IsNotNull();
    }

    // The original sends for 60 seconds. This sends a fixed number of messages while it receives.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/SessionReceiverLiveTests.cs#L1536-L1588
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SessionOrderingIsGuaranteed(bool prefetch, CancellationToken ct)
    {
        const int Count = 200;
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = await client.AcceptSessionAsync(
            scope["queue"], "session", new ServiceBusSessionReceiverOptions { PrefetchCount = prefetch ? 5 : 0 }, ct);
        var send = SendOneByOneAsync();

        var numbers = new List<long>();
        while (numbers.Count < Count)
        {
            foreach (var message in await receiver.ReceiveMessagesAsync(10, cancellationToken: ct))
            {
                numbers.Add(message.SequenceNumber);
                await receiver.CompleteMessageAsync(message, ct);
            }
        }

        await send;
        await Assert.That(numbers.SequenceEqual(Enumerable.Range(1, Count).Select(number => (long)number))).IsTrue();

        async Task SendOneByOneAsync()
        {
            for (var i = 0; i < Count; i++)
            {
                await SendAsync(client, scope, "session", 1, ct);
            }
        }
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L311-L333
    // The original measures both calls. Here the test hangs when the cancellation does not end the first one. The lock is as long as
    // the test may take, so the second call hangs when the server gave the session to the first one.
    [Test]
    [Timeout(HangingTest.Limit)]
    public async Task AcceptNextSessionRespectsCancellation(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.LongLockSessionQueue, ct);
        await using var client = CreateClientWithoutRetries(HangingTest.ClientLimit);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cancellation.CancelAfter(TimeSpan.FromSeconds(2));

        await Assert.That(async () => await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: cancellation.Token))
            .Throws<TaskCanceledException>();
        await SendAsync(client, scope, "session", 1, ct);
        await using var receiver = await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct);

        await Assert.That(receiver.SessionId).IsEqualTo("session");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L335-L344
    [Test]
    public async Task CanAcceptBlankSession(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();

        await using var receiver = await client.AcceptSessionAsync(scope["queue"], "", cancellationToken: ct);

        await Assert.That(receiver.SessionId).IsEqualTo("");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L369-L383
    [Test]
    public async Task SendSessionMessageToNonSessionfulEntityShouldNotThrow(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope, "session", 1, ct);

        var received = await client.CreateReceiver(scope["queue"]).ReceiveMessageAsync(cancellationToken: ct);

        await Assert.That(received.SessionId).IsEqualTo("session");
    }

    // The original expects an InvalidOperationException. But the SDK can report a refused message as sent, see "Limitations of the
    // SDKs" in docs/compatibility.md, so this checks that the queue did not store it. SenderTests checks the refusal with raw frames.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Sender/SenderLiveTests.cs#L385-L396
    [Test]
    public async Task SendNonSessionMessageToSessionfulEntityShouldThrow(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);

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

    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/session_receiver_test.go#L214-L245
    [Test]
    public async Task NonSessionReceiver(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);

        var exception = await Assert.That(async () => await receiver.ReceiveMessageAsync(cancellationToken: ct)).Throws<InvalidOperationException>();

        await Assert.That(exception!.Message).Contains(
            "It is not possible for an entity that requires sessions to create a non-sessionful message receiver.");
    }

    // The SDK looks for the text of the refusal. Azure's own words are not known.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L376-L456
    [Test]
    [Arguments("session")]
    [Arguments("it's 'quoted'")]
    [Arguments(null)]
    [Category("Unconfirmed")]
    public async Task Non_exclusive_session_is_not_supported(string? sessionId, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var options = new ServiceBusSessionReceiverOptions { EnableNonExclusiveSession = true };

        var exception = await Assert.That(async () => sessionId is null
            ? await client.AcceptNextSessionAsync(scope["queue"], options, ct)
            : await client.AcceptSessionAsync(scope["queue"], sessionId, options, ct)).Throws<NotSupportedException>();
        await Assert.That(exception!.Message).StartsWith("Non-exclusive session locking is not supported");

        // The client can still accept the same session exclusively.
        await using var receiver = await client.AcceptSessionAsync(scope["queue"], sessionId ?? "session", cancellationToken: ct);
        await Assert.That(receiver.IsSessionExclusive).IsTrue();
    }

    private static Task<ServiceBusSessionReceiver> AcceptAsync(
        ServiceBusClient client, EntityScope scope, string? sessionId, CancellationToken ct) => sessionId is null
            ? client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct)
            : client.AcceptSessionAsync(scope["queue"], sessionId, cancellationToken: ct);

    private static async Task<IReadOnlyList<ServiceBusMessage>> SendAsync(
        ServiceBusClient client, EntityScope scope, string sessionId, int count, CancellationToken ct)
    {
        ServiceBusMessage[] messages =
        [
            .. Enumerable.Range(0, count).Select(i => new ServiceBusMessage($"body {i}") { MessageId = $"{Guid.NewGuid()}", SessionId = sessionId }),
        ];

        // A client gives every sender of one entity a link of its own, so each call closes its sender.
        await using var sender = client.CreateSender(scope["queue"]);
        await sender.SendMessagesAsync(messages, ct);
        return messages;
    }

    private static async Task AssertReasonAsync(Func<Task> operation, ServiceBusFailureReason expected)
    {
        var exception = await Assert.That(operation).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(expected);
    }

    private ServiceBusClient CreateClientWithoutRetries(
        TimeSpan tryTimeout, bool enableCrossEntityTransactions = false) => broker.CreateClient(new ServiceBusClientOptions
    {
        EnableCrossEntityTransactions = enableCrossEntityTransactions,
        RetryOptions = new ServiceBusRetryOptions { TryTimeout = tryTimeout, MaxRetries = 0 },
    });
}
