// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs (CrossEntityTransactionConnectionDropped)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Collections.Concurrent;
using System.Transactions;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>
/// What an application may rely on when its connection breaks: a message lock outlives the connection, and settling or
/// expiry decides what happens to the message.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-transfers-locks-settlement
/// </summary>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class NetworkFaultTests(Route127Session broker)
{
    private static readonly Topology ShortLockQueues = new()
    {
        Queues = [new("a") { LockDuration = TimeSpan.FromSeconds(10) }, new("b")],
    };

    // The client cannot know whether a send that failed was stored, so it sends again with the same message id.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/duplicate-detection
    [Test]
    public async Task Resets_during_sends_store_every_message_exactly_once(CancellationToken ct)
    {
        const int Count = 1_000;
        const int ResetEvery = 50;
        await using var scope = await broker.CreateAsync(Topologies.DuplicateDetectionQueue, ct);
        await using var proxied = broker.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var sender = proxied.Client.CreateSender(scope["queue"]);

        for (var i = 0; i < Count; i++)
        {
            var send = SendUntilStoredAsync($"{i}");
            if (i % ResetEvery == ResetEvery / 2)
            {
                proxied.Proxy.Reset();
            }

            await send;
        }

        await using var direct = broker.CreateClient();
        await using var receiver = direct.CreateReceiver(scope["queue"]);
        var stored = new List<string>();
        while (await receiver.PeekMessagesAsync(250, cancellationToken: ct) is { Count: > 0 } peeked)
        {
            stored.AddRange(peeked.Select(message => message.MessageId));
        }

        await Assert.That(stored).IsEquivalentTo(Enumerable.Range(0, Count).Select(number => $"{number}"));
        await Assert.That(proxied.Proxy.AcceptedConnections).IsGreaterThanOrEqualTo(Count / ResetEvery);
        await proxied.AssertServerHoldsNoConnectionAsync(ct);

        async Task SendUntilStoredAsync(string id)
        {
            while (true)
            {
                try
                {
                    await sender.SendMessageAsync(new ServiceBusMessage("body") { MessageId = id }, ct);
                    return;
                }
                catch (ServiceBusException exception) when (exception.IsTransient)
                {
                    // More resets than the client has retries.
                }
            }
        }
    }

    // The stopped client holds the locks of what was on its way to it. Those messages follow when the locks expire.
    [Test]
    public async Task Client_that_stops_reading_does_not_stop_another_one_on_the_same_queue(CancellationToken ct)
    {
        const int Batches = 40;

        // 200 KB, which is below the largest batch.
        const int BatchSize = 25;
        await using var scope = await broker.CreateAsync(Topologies.MinimalLockQueue, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var sender = direct.CreateSender(scope["queue"]);
        await using var stopped = proxied.Client.CreateReceiver(
            scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 2 * Batches * BatchSize });
        await sender.SendMessageAsync(new ServiceBusMessage("first"), ct);
        await stopped.CompleteMessageAsync(await stopped.ReceiveMessageAsync(cancellationToken: ct), ct);

        // It has given credit for all messages.
        proxied.Proxy.BlackHole();
        var body = new BinaryData(new byte[8_000]);
        for (var batch = 0; batch < Batches; batch++)
        {
            await sender.SendMessagesAsync(
                Enumerable.Range(batch * BatchSize, BatchSize).Select(number => new ServiceBusMessage(body) { MessageId = $"{number}" }), ct);
        }

        await using var receiver = direct.CreateReceiver(scope["queue"]);
        var received = new HashSet<string>();
        while (received.Count < Batches * BatchSize)
        {
            foreach (var message in await receiver.ReceiveMessagesAsync(BatchSize, TimeSpan.FromSeconds(1), ct))
            {
                await receiver.CompleteMessageAsync(message, ct);
                received.Add(message.MessageId);
            }
        }

        proxied.Proxy.Reset();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    [Test]
    public async Task Cut_inside_a_frame_loses_no_message(CancellationToken ct)
    {
        const int Count = 100;
        await using var scope = await broker.CreateAsync(Topologies.ShortLockQueue, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient(RecoveryExtensions.FastRetries);
        var body = new BinaryData(new byte[2_000]);
        await direct.CreateSender(scope["queue"]).SendMessagesAsync(
            Enumerable.Range(0, Count).Select(number => new ServiceBusMessage(body) { MessageId = $"{number}" }), ct);
        await using var receiver = proxied.Client.CreateReceiver(scope["queue"], new ServiceBusReceiverOptions { PrefetchCount = 10 });
        var received = new HashSet<string>();

        // The first message shows that the handshake is over, so the next frames bring messages.
        await ReceiveOneAsync();
        var cut = proxied.Proxy.CutMidFrame();
        while (received.Count < Count)
        {
            await ReceiveOneAsync();
        }

        await Assert.That(cut.IsCompletedSuccessfully).IsTrue();
        await Assert.That(proxied.Proxy.AcceptedConnections).IsGreaterThan(1);
        await proxied.AssertServerHoldsNoConnectionAsync(ct);

        async Task ReceiveOneAsync()
        {
            // The client gets a message that was lost with the connection again when its lock has ended.
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
            if (message is null)
            {
                return;
            }

            received.Add(message.MessageId);
            try
            {
                await receiver.CompleteMessageAsync(message, ct);
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.MessageLockLost)
            {
                // The lock ended while the client connected again. The message comes back.
            }
        }
    }

    // The original allows the service 200 seconds to roll back. Here only the lock of the message has to end. The original also breaks
    // the connection inside of the SDK, which then throws InvalidOperationException. After a reset, the exception depends on when the
    // client notices it.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L944-L970
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L1035-L1071
    [Test]
    public async Task CrossEntityTransactionConnectionDropped(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(ShortLockQueues, ct);
        await using var direct = broker.CreateClient();
        var options = RecoveryExtensions.FastRetries;
        options.EnableCrossEntityTransactions = true;
        await using var proxied = broker.CreateProxiedClient(options);
        await direct.CreateSender(scope["a"]).SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var receiverA = proxied.Client.CreateReceiver(scope["a"]);
        var senderB = proxied.Client.CreateSender(scope["b"]);

        await InTransactionAsync(async _ =>
        {
            proxied.Proxy.Reset();
            await TryAsync(async () =>
            {
                await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "lost" }, ct);
                return true;
            });
        });
        await InTransactionAsync(async transaction =>
        {
            await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "2" }, ct);
            transaction.Complete();
        });

        await Assert.That((await direct.CreateReceiver(scope["b"]).ReceiveMessageAsync(cancellationToken: ct)).MessageId).IsEqualTo("2");
        await Assert.That(await direct.CreateReceiver(scope["b"]).PeekMessagesAsync(10, 0, ct)).HasSingleItem();
        await Assert.That(await direct.CreateReceiver(scope["a"]).PeekMessageAsync(cancellationToken: ct)).IsNull();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);

        // Completes the message in a transaction, and then does the rest of it. The lock is short, so it can end before the message is
        // completed when the machine pauses. Then nothing has happened in the transaction, and the message comes back.
        async Task InTransactionAsync(Func<TransactionScope, Task> continueAsync)
        {
            while (true)
            {
                // If the client opened the link to B first, the receiver is refused once, and the client starts again.
                var received = await Eventually.AssertAsync(
                    token => TryAsync(() => receiverA.ReceiveMessageAsync(TimeSpan.FromSeconds(5), token)),
                    message => message is not null, TimeSpan.FromMinutes(3), ct);
                await Assert.That(received!.MessageId).IsEqualTo("1");
                using var transaction = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
                try
                {
                    await receiverA.CompleteMessageAsync(received, ct);
                }
                catch (ServiceBusException exception) when (
                    exception.Reason == ServiceBusFailureReason.MessageLockLost && DateTimeOffset.UtcNow > received.LockedUntil.AddSeconds(-2))
                {
                    // The two seconds allow for the clock of the server. A lock that is lost earlier is a defect.
                    continue;
                }
                catch (InvalidCastException exception) when (SdkTransaction.IsFailedStart(exception))
                {
                    // Nothing has happened in the transaction, so the message comes back when its lock ends.
                    continue;
                }

                await continueAsync(transaction);
                return;
            }
        }

        static async Task<T?> TryAsync<T>(Func<Task<T>> operation)
        {
            try
            {
                return await operation();
            }
            catch (Exception exception) when (exception is ServiceBusException or InvalidOperationException)
            {
                return default;
            }
        }
    }

    [Test]
    public async Task Silent_client_loses_its_message_lock(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockQueue, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient();
        await direct.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var receiver = proxied.Client.CreateReceiver(scope["queue"]);
        var first = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        proxied.Proxy.BlackHole();

        await using var other = direct.CreateReceiver(scope["queue"]);
        var second = (await other.ReceiveManyAsync(1, ct))[0];
        await Assert.That(second.MessageId).IsEqualTo(first.MessageId);
        await Assert.That(second.DeliveryCount).IsEqualTo(2);
        await other.CompleteMessageAsync(second, ct);

        proxied.Proxy.Reset();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    // The server announces an idle timeout of 120 seconds and allows twice that, so this takes more than four minutes. Only
    // conformance-nightly.yml runs it. SilentClientTests in Route127.Azure.Tests has the same scenario with a fake clock.
    // https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#doc-doc-idle-time-out
    [Test]
    [Explicit]
    public async Task Silent_client_loses_its_connection(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var proxied = broker.CreateProxiedClient();
        await proxied.Client.CreateSender(scope["queue"]).SendManyAsync(1, ct);

        proxied.Proxy.BlackHole();

        await proxied.AssertServerDropsConnectionsAsync(TimeSpan.FromSeconds(270), ct);
    }

    [Test]
    public async Task Client_recovers_from_a_clean_close_and_from_refused_connections(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var proxied = broker.CreateProxiedClient(RecoveryExtensions.FastRetries);
        await using var processor = proxied.Client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { AutoCompleteMessages = false });
        var errors = new ProcessorErrors(exception => exception is ServiceBusException { IsTransient: true });
        var received = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            // Before the test goes on, because a fault during the completion would lose its answer.
            await args.CompleteMessageAsync(args.Message, ct);
            received.Enqueue(args.Message.Body.ToString());
        };
        await using var direct = broker.CreateClient();
        await using var sender = direct.CreateSender(scope["queue"]);
        await processor.StartProcessingAsync(ct);
        await sender.SendMessageAsync(new ServiceBusMessage("before"), ct);
        await UntilReceivedAsync("before");

        proxied.Proxy.RefuseNew();
        proxied.Proxy.Close();

        // Until then, the server can deliver the message to the closed connection. It would stay locked for a minute.
        await proxied.AssertServerDropsConnectionsAsync(TimeSpan.FromSeconds(30), ct);
        await sender.SendMessageAsync(new ServiceBusMessage("during"), ct);
        await RecoveryExtensions.UntilAsync(() => proxied.Proxy.RefusedConnections > 0, ct);
        proxied.Proxy.AcceptNew();
        await UntilReceivedAsync("during");

        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
        await proxied.AssertServerHoldsNoConnectionAsync(ct);

        async Task UntilReceivedAsync(string body)
        {
            await RecoveryExtensions.UntilAsync(() => received.Contains(body), ct);
            await errors.AssertNoneAsync();
        }
    }
}
