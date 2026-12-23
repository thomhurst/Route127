using System.Collections.Concurrent;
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
