// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs
//   (ProcessSessionMessage, ProcessConsumesAllMessages, AutoLockRenewalWorks, MaxCallsPerSessionRespected, CanReleaseSession,
//   SessionLockLostEventRaisedAfterExpiration, SessionLockLostEventRaisedAfterConnectionDropped,
//   SessionOrderingIsGuaranteedProcessor)
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorNetworkRecoveryLiveTests.cs
//   (NetworkLossStopsRenewalAndRecoversAfterActiveHandlerReturns)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Recovery;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class SessionProcessorTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L97-L200
    [Test]
    [Arguments(1, true)]
    [Arguments(5, true)]
    [Arguments(10, false)]
    [Arguments(20, false)]
    [Timeout(HangingTest.Limit)]
    public async Task ProcessSessionMessage(int numThreads, bool autoComplete, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient(HangingTest.CreatePatientOptions());
        var sessions = await client.CreateSender(scope["queue"]).SendToNewSessionsAsync(numThreads, messagesPerSession: 1, ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = numThreads, AutoCompleteMessages = autoComplete, SessionIdleTimeout = TimeSpan.FromSeconds(3),
        });
        var errors = new ProcessorErrors();
        var allClosed = NewSignal();
        var states = new ConcurrentDictionary<string, string>();
        var processed = new ConcurrentQueue<string>();
        var closed = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.SessionInitializingAsync += async args =>
        {
            var state = Guid.NewGuid().ToString();
            await args.SetSessionStateAsync(new BinaryData(state), ct);
            await Assert.That(states.TryAdd(args.SessionId, state)).IsTrue();
        };
        processor.SessionClosingAsync += async args =>
        {
            await Assert.That(args.Identifier).IsEqualTo(processor.Identifier);
            await Assert.That((await args.GetSessionStateAsync(ct)).ToString()).IsEqualTo(states[args.SessionId]);
            closed.Enqueue(args.SessionId);
            if (closed.Count == numThreads)
            {
                allClosed.TrySetResult();
            }
        };
        processor.ProcessMessageAsync += async args =>
        {
            await Assert.That(args.Message.SessionId).IsEqualTo(args.SessionId);
            await Assert.That(args.SessionLockedUntil).IsGreaterThan(DateTimeOffset.UtcNow);
            if (!autoComplete)
            {
                await args.CompleteMessageAsync(args.Message, ct);
            }

            processed.Enqueue(args.SessionId);
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(allClosed.Task, ct);
        // The original measures this. Here the test hangs when stopping waits for the receive calls of the client.
        await processor.StopProcessingAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(states.Keys).IsEquivalentTo(sessions);
        await Assert.That(processed).IsEquivalentTo(sessions);
        await Assert.That(closed).IsEquivalentTo(sessions);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L455-L543
    [Test]
    [Arguments(1, true)]
    [Arguments(5, false)]
    [Arguments(10, true)]
    [Arguments(20, false)]
    public async Task ProcessConsumesAllMessages(int numThreads, bool autoComplete, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = CreateClientWithoutRetries();
        var sessions = await client.CreateSender(scope["queue"]).SendToNewSessionsAsync(numThreads, messagesPerSession: 1, ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = numThreads, AutoCompleteMessages = autoComplete, PrefetchCount = 5,
        });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var processed = new ConcurrentQueue<string>();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            if (!autoComplete)
            {
                await args.CompleteMessageAsync(args.Message, ct);
            }

            await Assert.That(args.Message.SessionId).IsEqualTo(args.SessionId);
            processed.Enqueue(args.SessionId);
            if (processed.Count == numThreads)
            {
                all.TrySetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.CloseAsync(ct);

        await Assert.That(processed).IsEquivalentTo(sessions);
        if (!autoComplete)
        {
            // Closing the processor can cancel an automatic completion, so only the other cases have an empty queue.
            await AssertNoSessionIsAvailableAsync(scope, ct);
            await errors.AssertNoneAsync();
        }
    }

    // As in the test for messages, this waits until the first lock has ended.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L704-L779
    [Test]
    [Arguments(1, 1)]
    [Arguments(10, 2)]
    [Arguments(20, 3)]
    public async Task AutoLockRenewalWorks(int numThreads, int maxCallsPerSession, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockSessionQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendToNewSessionsAsync(numThreads, messagesPerSession: 1, ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = numThreads,
            AutoCompleteMessages = false,
            MaxConcurrentCallsPerSession = maxCallsPerSession,
            SessionIdleTimeout = TimeSpan.FromSeconds(30),
        });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var count = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var firstLockedUntil = args.SessionLockedUntil;
            await RecoveryExtensions.UntilExpiredAsync(firstLockedUntil, ct);
            await Assert.That(args.SessionLockedUntil).IsGreaterThan(firstLockedUntil);
            await args.CompleteMessageAsync(args.Message, args.CancellationToken);
            if (Interlocked.Increment(ref count) == numThreads)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(count).IsEqualTo(numThreads);
    }

    // The original holds each handler for two seconds. This holds the first handlers until as many run together as the options allow.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L1663-L1734
    [Test]
    [Arguments(10, 10, 1)]
    [Arguments(10, 5, 2)]
    [Arguments(10, 20, 5)]
    public async Task MaxCallsPerSessionRespected(int numSessions, int maxConcurrentSessions, int maxCallsPerSession, CancellationToken ct)
    {
        const int MessagesPerSession = 10;
        var maxCalls = Math.Min(numSessions, maxConcurrentSessions) * maxCallsPerSession;
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendToNewSessionsAsync(numSessions, MessagesPerSession, ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = maxConcurrentSessions,
            MaxConcurrentCallsPerSession = maxCallsPerSession,
            SessionIdleTimeout = TimeSpan.FromSeconds(3),
        });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var full = NewSignal();
        var active = new ConcurrentDictionary<string, int>();
        var totalActive = 0;
        var count = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            await Assert.That(active.AddOrUpdate(args.SessionId, 1, (_, calls) => calls + 1)).IsLessThanOrEqualTo(maxCallsPerSession);
            var total = Interlocked.Increment(ref totalActive);
            await Assert.That(total).IsLessThanOrEqualTo(maxCalls);
            if (total == maxCalls)
            {
                full.TrySetResult();
            }

            // No session can have more than its share, so every session has all its calls when this ends.
            await full.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
            await args.CompleteMessageAsync(args.Message, ct);
            Interlocked.Decrement(ref totalActive);
            active.AddOrUpdate(args.SessionId, 0, (_, calls) => calls - 1);
            if (Interlocked.Increment(ref count) == numSessions * MessagesPerSession)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(count).IsEqualTo(numSessions * MessagesPerSession);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L1977-L2051
    [Test]
    [Arguments(1)]
    [Arguments(5)]
    [Arguments(10)]
    [Arguments(50)]
    public async Task CanReleaseSession(int maxCallsPerSession, CancellationToken ct)
    {
        const int Count = 100;
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = CreateClientWithoutRetries();
        await client.CreateSender(scope["queue"]).SendMessagesAsync(
            Enumerable.Range(0, Count).Select(number => new ServiceBusMessage($"{number}") { SessionId = "sessionId" }), ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentSessions = 1, MaxConcurrentCallsPerSession = maxCallsPerSession,
        });
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var received = 0;
        var receivedAtFirstClose = 0;
        var closes = 0;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.SessionClosingAsync += _ =>
        {
            if (Interlocked.Increment(ref closes) == 1)
            {
                receivedAtFirstClose = Volatile.Read(ref received);
            }

            return Task.CompletedTask;
        };
        processor.ProcessMessageAsync += args =>
        {
            var number = Interlocked.Increment(ref received);
            if (number == Count / 2)
            {
                args.ReleaseSession();
            }

            if (number == Count)
            {
                all.SetResult();
            }

            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(all.Task, ct);
        await processor.CloseAsync(ct);

        await errors.AssertNoneAsync();
        await Assert.That(received).IsEqualTo(Count);
        // The calls that were running when the session was released can take all the messages that are left.
        await Assert.That(closes).IsEqualTo(receivedAtFirstClose < Count ? 2 : 1);
        await AssertNoSessionIsAvailableAsync(scope, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L2626-L2670
    [Test]
    public async Task SessionLockLostEventRaisedAfterExpiration(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockSessionQueue, ct);
        await using var client = broker.CreateClient();
        await SendAsync(client, scope["queue"], "message", ct);
        await using var processor = client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentCallsPerSession = 1, MaxConcurrentSessions = 1, MaxAutoLockRenewalDuration = TimeSpan.Zero, AutoCompleteMessages = false,
        });
        var errors = new ProcessorErrors(RecoveryExtensions.IsSessionLost);
        var done = NewSignal();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var losses = new ConcurrentQueue<(string LockToken, DateTimeOffset LockedUntil)>();
            args.SessionLockLostAsync += lost =>
            {
                losses.Enqueue((lost.Message.LockToken, lost.SessionLockedUntil));
                return Task.CompletedTask;
            };
            await args.CompleteMessageAsync(args.Message, ct);
            await RecoveryExtensions.UntilAsync(() => !losses.IsEmpty, ct);

            await Assert.That(losses.Single()).IsEqualTo((args.Message.LockToken, args.SessionLockedUntil));
            await Assert.That(args.CancellationToken.IsCancellationRequested).IsFalse();
            done.SetResult();
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(done.Task, ct);
        await processor.CloseAsync(ct);
        await errors.AssertNoneAsync();
    }

    // The client raises the event without asking the server, so this also checks that another client can take the session:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L1726
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L2672-L2720
    [Test]
    public async Task SessionLockLostEventRaisedAfterConnectionDropped(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockSessionQueue, ct);
        await using var direct = CreateClientWithoutRetries();
        await using var proxied = broker.CreateProxiedClient();
        await SendAsync(direct, scope["queue"], "message", ct);
        await using var processor = proxied.Client.CreateSessionProcessor(scope["queue"], new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentCallsPerSession = 1, MaxConcurrentSessions = 1, AutoCompleteMessages = false,
        });
        var errors = new ProcessorErrors(RecoveryExtensions.IsSessionLost);
        var done = NewSignal();
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            var losses = new ConcurrentQueue<(string LockToken, Exception? Exception)>();
            args.SessionLockLostAsync += lost =>
            {
                losses.Enqueue((lost.Message.LockToken, lost.Exception));
                return Task.CompletedTask;
            };
            await args.CompleteMessageAsync(args.Message, ct);

            proxied.Proxy.Reset();

            await RecoveryExtensions.UntilAsync(() => !losses.IsEmpty, ct);
            var (lockToken, exception) = losses.Single();
            await Assert.That(lockToken).IsEqualTo(args.Message.LockToken);
            await Assert.That(exception is null || RecoveryExtensions.IsSessionLost(exception)).IsTrue().Because($"the event had {exception}");
            await Assert.That(args.CancellationToken.IsCancellationRequested).IsFalse();
            await using var other = await direct.AcceptWhenFreeAsync(scope["queue"], "session", TimeSpan.FromSeconds(15), ct);
            done.SetResult();
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(done.Task, ct);
        await processor.CloseAsync(ct);
        await errors.AssertNoneAsync();

        await proxied.AssertServerHoldsNoConnectionAsync(ct);
    }

    // The original sends for 60 seconds. This sends a fixed number of messages while the processor runs.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorLiveTests.cs#L2766-L2821
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task SessionOrderingIsGuaranteedProcessor(bool prefetch, bool useSpecificSession, CancellationToken ct)
    {
        const int Count = 200;
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var options = new ServiceBusSessionProcessorOptions
        {
            MaxConcurrentCallsPerSession = 1, MaxConcurrentSessions = 1, PrefetchCount = prefetch ? 5 : 0,
        };
        if (useSpecificSession)
        {
            options.SessionIds.Add("session");
        }

        await using var processor = client.CreateSessionProcessor(scope["queue"], options);
        var errors = new ProcessorErrors();
        var all = NewSignal();
        var last = 0L;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            await Assert.That(args.Message.SequenceNumber).IsEqualTo(last + 1);
            last = args.Message.SequenceNumber;
            if (last == Count)
            {
                all.SetResult();
            }
        };

        await processor.StartProcessingAsync(ct);
        for (var i = 0; i < Count; i++)
        {
            await SendAsync(client, scope["queue"], $"{i}", ct);
        }

        await errors.WaitAsync(all.Task, ct);
        await processor.StopProcessingAsync(ct);
        await errors.AssertNoneAsync();
    }

    // The original looks at private members to see that renewal has stopped. This uses the token that tells the application.
    // The original uses WebSockets, which https://github.com/thomhurst/Route127/issues/37 covers.
    // The original also expects the processor to recover without help. Version 7.21.0 of the client cannot do that when a handler
    // was running, so a second processor of the same client takes over: https://github.com/thomhurst/Route127/issues/197.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Processor/SessionProcessorNetworkRecoveryLiveTests.cs#L21-L145
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task NetworkLossStopsRenewalAndRecoversAfterActiveHandlerReturns(bool fixedSession, bool infiniteRenewal, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.ShortLockSessionTopic, ct);
        await using var direct = broker.CreateClient();
        await using var proxied = broker.CreateProxiedClient();
        await SendAsync(direct, scope["topic"], "seed", ct);
        var options = new ServiceBusSessionProcessorOptions
        {
            AutoCompleteMessages = false,
            MaxAutoLockRenewalDuration = infiniteRenewal ? Timeout.InfiniteTimeSpan : TimeSpan.FromMinutes(5),
            MaxConcurrentSessions = 1,
            MaxConcurrentCallsPerSession = 1,
        };
        if (fixedSession)
        {
            options.SessionIds.Add("session");
        }

        await using var processor = proxied.Client.CreateSessionProcessor(scope["topic"], "sub", options);
        var errors = new ProcessorErrors(exception => RecoveryExtensions.IsSessionLost(exception) || exception is ServiceBusException { IsTransient: true });
        var renewalStopped = NewSignal();
        var release = NewSignal();
        var recovered = NewSignal();
        var isFirst = true;
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += OnMessageAsync;

        await processor.StartProcessingAsync(ct);
        try
        {
            await errors.WaitAsync(renewalStopped.Task, ct);
            await SendAsync(direct, scope["topic"], "sentinel", ct);
        }
        finally
        {
            // Also after a failure, because disposing the processor waits for the handler.
            release.SetResult();
        }

        await processor.CloseAsync(ct);
        await using var next = proxied.Client.CreateSessionProcessor(scope["topic"], "sub", options);
        next.ProcessErrorAsync += errors.OnErrorAsync;
        next.ProcessMessageAsync += OnMessageAsync;
        await next.StartProcessingAsync(ct);
        await errors.WaitAsync(recovered.Task, ct);
        await next.CloseAsync(ct);
        await errors.AssertNoneAsync();

        await proxied.AssertServerHoldsNoConnectionAsync(ct);

        async Task OnMessageAsync(ProcessSessionMessageEventArgs args)
        {
            if (isFirst)
            {
                isFirst = false;
                args.SessionLockLostAsync += _ =>
                {
                    renewalStopped.TrySetResult();
                    return Task.CompletedTask;
                };
                proxied.Proxy.Reset();
                await release.Task.WaitAsync(ct);
                return;
            }

            await args.CompleteMessageAsync(args.Message, ct);
            if (args.Message.Body.ToString() == "sentinel")
            {
                recovered.SetResult();
            }
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task SendAsync(ServiceBusClient client, string entity, string body, CancellationToken ct)
    {
        await using var sender = client.CreateSender(entity);
        await sender.SendMessageAsync(new ServiceBusMessage(body) { SessionId = "session" }, ct);
    }

    private ServiceBusClient CreateClientWithoutRetries() => broker.CreateClient(new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(5), MaxRetries = 0 },
    });

    private async Task AssertNoSessionIsAvailableAsync(EntityScope scope, CancellationToken ct)
    {
        await using var client = CreateClientWithoutRetries();
        var exception = await Assert.That(async () => await client.AcceptNextSessionAsync(scope["queue"], cancellationToken: ct)).Throws<ServiceBusException>();
        await Assert.That(exception!.Reason).IsEqualTo(ServiceBusFailureReason.ServiceTimeout);
    }
}
