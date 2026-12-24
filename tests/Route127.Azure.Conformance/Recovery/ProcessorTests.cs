// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs
//   (ProcessMessages, AutoLockRenewalWorks, MaxAutoLockRenewalDurationRespected, ProcessDlq, CanUpdateConcurrency,
//   CanUpdatePrefetchCount, StopProcessingDoesNotResultInRedeliveredMessages, MessageLockLostEventRaisedAfterExpiration,
//   MessageLockLostEventNotRaisedAfterConnectionDropped)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.Recovery;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class ProcessorTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L21-L87
    [Test]
    [Arguments(1, false)]
    [Arguments(5, true)]
    [Arguments(10, false)]
    [Arguments(20, true)]
    [Timeout(HangingTest.Limit)]
    public async Task ProcessMessages(int numThreads, bool autoComplete, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
        await client.CreateSender(scope["queue"]).SendManyAsync(numThreads * 2, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = numThreads, AutoCompleteMessages = autoComplete, PrefetchCount = 20,
        });
        var errors = new ProcessorErrors();
        var enough = NewSignal();
        var count = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            await Assert.That(args.EntityPath).IsEqualTo(processor.EntityPath);
            await Assert.That(args.FullyQualifiedNamespace).IsEqualTo(processor.FullyQualifiedNamespace);
            if (!autoComplete)
            {
                await args.CompleteMessageAsync(args.Message, ct);
            }

            if (Interlocked.Increment(ref count) == numThreads)
            {
                enough.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(enough.Task, ct);
        // The original measures this. Here the test hangs when stopping waits for the receive calls of the client.
        await processor.StopProcessingAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(count).IsBetween(numThreads, numThreads * 2);
    }

    // The original waits as long as the lock lasts. This waits until the first lock has ended.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L257-L327
    [Test]
    [Arguments(1)]
    [Arguments(10)]
    [Arguments(20)]
    public async Task AutoLockRenewalWorks(int numThreads, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(numThreads, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = numThreads, AutoCompleteMessages = false,
        });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var count = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var firstLockedUntil = args.Message.LockedUntil;
            await RecoveryExtensions.UntilExpiredAsync(firstLockedUntil, ct);
            await Assert.That(args.Message.LockedUntil).IsGreaterThan(firstLockedUntil);
            await args.CompleteMessageAsync(args.Message, args.CancellationToken);
            if (Interlocked.Increment(ref count) == numThreads)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await Assert.That(processor.IsProcessing).IsTrue();
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();

        await Assert.That(processor.IsProcessing).IsFalse();
        await Assert.That(count).IsEqualTo(numThreads);
        await AssertEmptyAsync(client, scope, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L328-L406
    [Test]
    [Arguments(1, 0)]
    [Arguments(5, 0)]
    [Arguments(10, 1)]
    [Arguments(20, 1)]
    public async Task MaxAutoLockRenewalDurationRespected(int numThreads, int autoLockRenewalDuration, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(numThreads, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = numThreads,
            AutoCompleteMessages = false,
            MaxAutoLockRenewalDuration = TimeSpan.FromSeconds(autoLockRenewalDuration),
        });
        var errors = new ProcessorErrors();
        var enough = NewSignal();
        var count = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var lockLost = new ConcurrentQueue<Exception?>();
            args.MessageLockLostAsync += lost =>
            {
                lockLost.Enqueue(lost.Exception);
                return Task.CompletedTask;
            };
            var lockedUntil = args.Message.LockedUntil;
            await RecoveryExtensions.UntilExpiredAsync(lockedUntil, ct);
            if (args.CancellationToken.IsCancellationRequested)
            {
                // The test has ended. The messages come back while it stops the processor.
                return;
            }

            await Assert.That(args.Message.LockedUntil).IsEqualTo(lockedUntil);
            await RecoveryExtensions.UntilAsync(() => !lockLost.IsEmpty, ct);
            // No exception, because the client gave up the lock by itself.
            await Assert.That(lockLost.Single()).IsNull();
            var exception = await Assert.That(() => args.CompleteMessageAsync(args.Message, ct)).Throws<ServiceBusException>();
            await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
            if (Interlocked.Increment(ref count) == numThreads)
            {
                enough.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(enough.Task, ct);
        await processor.StopProcessingAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(count).IsGreaterThanOrEqualTo(numThreads);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L880-L931
    [Test]
    public async Task ProcessDlq(CancellationToken ct)
    {
        const int Count = 10;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = await client.CreateSender(scope["queue"]).SendManyAsync(Count, ct);
        await using var receiver = client.CreateReceiver(scope["queue"]);
        foreach (var message in await receiver.ReceiveManyAsync(Count, ct))
        {
            await receiver.DeadLetterMessageAsync(message, cancellationToken: ct);
        }

        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { SubQueue = SubQueue.DeadLetter });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var received = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += args =>
        {
            received.Enqueue(args.Message.MessageId);
            if (received.Count == Count)
            {
                all.TrySetResult();
            }

            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();

        await Assert.That(received).IsEquivalentTo(sent.Select(message => message.MessageId));
    }

    // The original reads the number of receive loops from a private member. This counts the handlers that run together.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L1017-L1076
    [Test]
    public async Task CanUpdateConcurrency(CancellationToken ct)
    {
        const int Count = 200;
        const int Loops = 20;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(Count, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { MaxConcurrentCalls = Loops });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var reduced = NewSignal();
        var five = NewSignal();
        var loops = new ConcurrentQueue<CancellationToken>();
        var started = 0;
        var finished = 0;
        var active = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var concurrent = Interlocked.Increment(ref active);
            var number = Interlocked.Increment(ref started);
            if (number <= Loops)
            {
                // Every receive loop holds a message until the client has cancelled all loops but one. Otherwise this test can hang:
                // - The client waits for the cancelled loops before it starts new ones, but their handlers can wait for five below.
                //   https://github.com/Azure/azure-sdk-for-net/blob/Azure.Messaging.ServiceBus_7.21.0/sdk/servicebus/Azure.Messaging.ServiceBus/src/Processor/ServiceBusProcessor.cs#L1109-L1127
                // - A receive that is cancelled while its message arrives loses the message, which stays locked.
                loops.Enqueue(args.CancellationToken);
                if (number == Loops)
                {
                    await RecoveryExtensions.UntilAsync(() => loops.Count == Loops, ct);
                    processor.UpdateConcurrency(1);
                    await Assert.That(processor.MaxConcurrentCalls).IsEqualTo(1);
                    await RecoveryExtensions.UntilAsync(() => loops.Count(loop => loop.IsCancellationRequested) == Loops - 1, ct);
                    reduced.SetResult();
                }

                await RecoveryExtensions.UntilSignalledAsync(reduced.Task, ct);
            }
            else if (number == 150)
            {
                await Assert.That(concurrent).IsEqualTo(1);
                processor.UpdateConcurrency(10);
                await Assert.That(processor.MaxConcurrentCalls).IsEqualTo(10);
            }
            else if (number is > 150 and <= 175)
            {
                // Holds the first handlers until enough run together, so this does not depend on speed.
                if (concurrent >= 5)
                {
                    five.TrySetResult();
                }

                await RecoveryExtensions.UntilSignalledAsync(five.Task, ct);
                await Assert.That(concurrent).IsLessThanOrEqualTo(10);
            }

            Interlocked.Decrement(ref active);
            if (Interlocked.Increment(ref finished) == Count)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
    }

    // As above, this counts handlers and not receive loops. The client asks for another message only when it has settled one,
    // so the prefetch count also limits the handlers that run together. The original expects 15 of 20 loops at the end.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L1078-L1139
    [Test]
    public async Task CanUpdatePrefetchCount(CancellationToken ct)
    {
        const int Count = 200;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(Count, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { MaxConcurrentCalls = 20 });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var five = NewSignal();
        var started = 0;
        var finished = 0;
        var active = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var concurrent = Interlocked.Increment(ref active);
            var number = Interlocked.Increment(ref started);
            if (number is 100 or 150)
            {
                var prefetch = number == 100 ? 1 : 10;
                processor.UpdatePrefetchCount(prefetch);
                await Assert.That((processor.MaxConcurrentCalls, processor.PrefetchCount)).IsEqualTo((20, prefetch));
            }
            else if (number is > 150 and <= 175)
            {
                if (concurrent >= 5)
                {
                    five.TrySetResult();
                }

                await RecoveryExtensions.UntilSignalledAsync(five.Task, ct);
            }

            await Assert.That(concurrent).IsLessThanOrEqualTo(20);
            Interlocked.Decrement(ref active);
            if (Interlocked.Increment(ref finished) == Count)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
    }

    // The original sends every second, and holds each handler for two seconds so that its link gets more messages. This holds
    // the handler until the next message was sent.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L1141-L1210
    [Test]
    public async Task StopProcessingDoesNotResultInRedeliveredMessages(CancellationToken ct)
    {
        const int Count = 20;
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sent = 0;
        var deliveryCounts = new ConcurrentQueue<int>();

        var send = SendAsync();
        await ReceiveAsync(untilCount: 1);
        await ReceiveAsync(untilCount: Count);
        await send;

        await Assert.That(deliveryCounts.Count).IsEqualTo(Count);
        await Assert.That(deliveryCounts.All(count => count == 1)).IsTrue();

        async Task SendAsync()
        {
            await using var sender = client.CreateSender(scope["queue"]);
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(250));
            while (sent < Count && await timer.WaitForNextTickAsync(ct))
            {
                await sender.SendMessageAsync(new ServiceBusMessage(), ct);
                Interlocked.Increment(ref sent);
            }
        }

        async Task ReceiveAsync(int untilCount)
        {
            await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions { MaxConcurrentCalls = 5 });
            var errors = new ProcessorErrors();
            var enough = NewSignal();
            processor.ProcessErrorAsync += errors.OnErrorAsync;
            processor.ProcessMessageAsync += async args =>
            {
                await args.CompleteMessageAsync(args.Message, ct);
                var sentBefore = Volatile.Read(ref sent);
                await RecoveryExtensions.UntilAsync(() => Volatile.Read(ref sent) is var now && (now > sentBefore || now == Count), ct);
                deliveryCounts.Enqueue(args.Message.DeliveryCount);
                if (deliveryCounts.Count >= untilCount)
                {
                    enough.TrySetResult();
                }
            };
            await processor.StartProcessingAsync(ct);
            await errors.WaitAsync(enough.Task, ct);
            await processor.StopProcessingAsync(ct);
            await errors.AssertNoneAsync();
        }
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L1465-L1513
    [Test]
    public async Task MessageLockLostEventRaisedAfterExpiration(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var processor = client.CreateProcessor(scope["queue"], new ServiceBusProcessorOptions
        {
            MaxAutoLockRenewalDuration = TimeSpan.Zero, AutoCompleteMessages = false,
        });
        var errors = new ProcessorErrors();
        var done = NewSignal();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var lostLocks = new ConcurrentQueue<string>();
            args.MessageLockLostAsync += lost =>
            {
                lostLocks.Enqueue(lost.Message.LockToken);
                return Task.CompletedTask;
            };
            await args.CompleteMessageAsync(args.Message, ct);
            await RecoveryExtensions.UntilAsync(() => !lostLocks.IsEmpty, ct);

            await Assert.That(lostLocks.Single()).IsEqualTo(args.Message.LockToken);
            await Assert.That(args.CancellationToken.IsCancellationRequested).IsFalse();
            done.SetResult();
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(done.Task, ct);
        await processor.CloseAsync(ct);
        await errors.AssertNoneAsync();
    }

    // The original waits for twice the lock time. This waits until the first lock and the first renewed one have ended, and
    // also completes the message, which the original does not check.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/ProcessorLiveTests.cs#L1515-L1569
    [Test]
    public async Task MessageLockLostEventNotRaisedAfterConnectionDropped(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.HalfMinuteLockQueue, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient();
        await direct.CreateSender(scope["queue"]).SendManyAsync(1, ct);
        await using var processor = proxied.Client.CreateProcessor(
            scope["queue"], new ServiceBusProcessorOptions { AutoCompleteMessages = false });
        var errors = new ProcessorErrors(exception => exception is ServiceBusException { IsTransient: true });
        var done = NewSignal();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var isLockLost = false;
            args.MessageLockLostAsync += _ =>
            {
                Volatile.Write(ref isLockLost, true);
                return Task.CompletedTask;
            };
            var firstLockedUntil = args.Message.LockedUntil;
            var connections = proxied.Proxy.AcceptedConnections;

            proxied.Proxy.Reset();

            await proxied.WaitForReconnectAsync(connections, ct);
            await RecoveryExtensions.UntilAsync(() => args.Message.LockedUntil > firstLockedUntil, ct);
            await RecoveryExtensions.UntilExpiredAsync(args.Message.LockedUntil, ct);
            await Assert.That(Volatile.Read(ref isLockLost)).IsFalse();
            await Assert.That(args.CancellationToken.IsCancellationRequested).IsFalse();
            await Assert.That(args.Message.DeliveryCount).IsEqualTo(1);
            await args.CompleteMessageAsync(args.Message, ct);
            done.SetResult();
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(done.Task, ct);
        await processor.CloseAsync(ct);
        await errors.AssertNoneAsync();

        await AssertEmptyAsync(direct, scope, ct);
        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task AssertEmptyAsync(ServiceBusClient client, EntityScope scope, CancellationToken ct)
    {
        await using var receiver = client.CreateReceiver(scope["queue"]);
        await Assert.That(await receiver.PeekMessageAsync(fromSequenceNumber: 1, ct)).IsNull();
    }
}
