// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs
//   (TransactionalSendCommit, TransactionalSendMultipleSessions, TransactionalSendMultipleSessionsRollback,
//   TransactionalCancelScheduleRollback, TransactionalSendAndReceiveSubscription, TransactionalSendRollback,
//   TransactionalCompleteRollback, TransactionCommitWorksUsingSendersAndReceiversFromSameClients,
//   CanUseSameSenderBothWithinAndOutsideTransactionSimultaneously, TransactionCommitThrowsUsingDifferentClientsToSameEntity,
//   TransactionRollbackWorksAcrossClientsUsingSameConnectionToSameEntity, CrossEntityTransactionReceivesFirst,
//   CrossEntityTransactionReceivesFirstRollbackSubscription, CrossEntityTransactionReceivesFirstRollback,
//   CrossEntityTransactionFirstOperationTransacted, CrossEntityTransactionSendsFirst, CrossEntityTransactionSendsFirstRollback,
//   CrossEntityTransactionProcessorRollback, CrossEntityTransactionProcessor, CrossEntityTransactionSessionProcessorRollback,
//   CrossEntityTransactionSessionProcessor)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Transactions;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Recovery;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>
/// Transactions of the .NET SDK. The originals wait two seconds after a transaction, or receive for some seconds to see that a
/// queue is empty. These look at the messages of the entity instead. The cases with partitioned entities are left out.
/// </summary>
/// <remarks>
/// The end of a scope waits for a commit, but not for a rollback:
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpTransactionEnlistment.cs#L70-L133
/// </remarks>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class TransactionTests(Route127Session broker)
{
    // Only ends a test that would wait forever.
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(60);

    private static readonly Topology Queues = new() { Queues = [new("a"), new("b"), new("c")] };

    private static readonly Topology SessionQueues = new()
    {
        Queues = [new("a") { RequiresSession = true }, new("b") { RequiresSession = true }, new("c") { RequiresSession = true }],
    };

    private static readonly Topology QueuesAndTopic = new()
    {
        Queues = [new("a"), new("b")],
        Topics = [new("c") { Subscriptions = [new("sub")] }],
    };

    private static readonly Topology SessionQueuesAndTopic = new()
    {
        Queues = [new("a") { RequiresSession = true }, new("b") { RequiresSession = true }],
        Topics = [new("c") { Subscriptions = [new("sub") { RequiresSession = true }] }],
    };

    private static readonly Topology TopicAndQueues = new()
    {
        Topics = [new("a") { Subscriptions = [new("sub")] }],
        Queues = [new("b"), new("c")],
    };

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L14-L44
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TransactionalSendCommit(bool sessionEnabled, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(sessionEnabled ? Topologies.SessionQueue : Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var message = CreateMessage("sent", sessionEnabled);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await client.CreateSender(scope["queue"]).SendMessageAsync(message, ct);
            await Assert.That(await PeekAsync(scope["queue"], ct)).IsEmpty();
            transaction.Complete();
        });

        await using var receiver = await CreateReceiverAsync(client, scope["queue"], sessionEnabled, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.MessageId).IsEqualTo("sent");
        await Assert.That(received.Body.ToString()).IsEqualTo(message.Body.ToString());
        await receiver.CompleteMessageAsync(received, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L46-L79
    [Test]
    public async Task TransactionalSendMultipleSessions(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage("1") { MessageId = "1", SessionId = "session1" }, ct);
            await sender.ScheduleMessageAsync(
                new ServiceBusMessage("2") { MessageId = "2", SessionId = "session2" }, DateTimeOffset.UtcNow, ct);
            transaction.Complete();
        });

        foreach (var number in (string[])["1", "2"])
        {
            await using var receiver = await client.AcceptSessionAsync(scope["queue"], $"session{number}", cancellationToken: ct);
            var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
            await Assert.That(received.MessageId).IsEqualTo(number);
            await receiver.CompleteMessageAsync(received, ct);
        }
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L81-L106
    [Test]
    public async Task TransactionalSendMultipleSessionsRollback(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);

        await SdkTransaction.RunAsync(async _ =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage("1") { MessageId = "1", SessionId = "session1" }, ct);
            await sender.ScheduleMessageAsync(
                new ServiceBusMessage("2") { MessageId = "2", SessionId = "session2" }, DateTimeOffset.UtcNow.AddMinutes(1), ct);
        });

        await AssertNothingElseArrivesAsync(sender, scope["queue"], ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L108-L127
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TransactionalCancelScheduleRollback(bool commits, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        var number = await sender.ScheduleMessageAsync(new ServiceBusMessage { MessageId = "later" }, DateTimeOffset.UtcNow.AddHours(1), ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await sender.CancelScheduledMessageAsync(number, ct);
            await Assert.That(await PeekAsync(scope["queue"], ct)).IsEquivalentTo(["later"]);
            if (commits)
            {
                transaction.Complete();
            }
        });

        if (!commits)
        {
            // The rollback is over when the message can be cancelled again.
            await UntilRolledBackAsync(() => sender.CancelScheduledMessageAsync(number, ct), ct);
        }

        await Assert.That(await PeekAsync(scope["queue"], ct)).IsEmpty();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L129-L154
    [Test]
    public async Task TransactionalSendAndReceiveSubscription(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Topic, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["topic"]);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var receiver = client.CreateReceiver(scope["topic"], "first");
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "2" }, ct);
            await receiver.CompleteMessageAsync(received, ct);
            transaction.Complete();
        });

        received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.MessageId).IsEqualTo("2");
        await receiver.CompleteMessageAsync(received, ct);
        await Assert.That(await PeekAsync(scope["topic"], ct, "first")).IsEmpty();
        await Assert.That(await PeekAsync(scope["topic"], ct, "second")).IsEquivalentTo(["1", "2"]);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L156-L188
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TransactionalSendRollback(bool sessionEnabled, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(sessionEnabled ? Topologies.SessionQueue : Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);

        await SdkTransaction.RunAsync(async _ =>
        {
            await sender.SendMessageAsync(CreateMessage("sent", sessionEnabled), ct);
        });

        await AssertNothingElseArrivesAsync(sender, scope["queue"], ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L190-L251
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task TransactionalCompleteRollback(bool sessionEnabled, bool completeInTransactionAfterRollback, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(sessionEnabled ? Topologies.SessionQueue : Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await client.CreateSender(scope["queue"]).SendMessageAsync(CreateMessage("sent", sessionEnabled), ct);
        await using var receiver = await CreateReceiverAsync(client, scope["queue"], sessionEnabled, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await receiver.DeferMessageAsync(received, cancellationToken: ct);
        var deferred = await receiver.ReceiveDeferredMessageAsync(received.SequenceNumber, ct);

        await SdkTransaction.RunAsync(async _ =>
        {
            await receiver.CompleteMessageAsync(deferred, ct);
        });

        await UntilRolledBackAsync(
            () => completeInTransactionAfterRollback
                ? SdkTransaction.RunAsync(async transaction =>
                {
                    await receiver.CompleteMessageAsync(deferred, ct);
                    transaction.Complete();
                })
                : receiver.CompleteMessageAsync(deferred, ct),
            ct);

        var lost = await Assert.That(async () => await receiver.CompleteMessageAsync(deferred, ct)).Throws<ServiceBusException>();
        await Assert.That(lost!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
        await Assert.That(await PeekAsync(scope["queue"], ct)).IsEmpty();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L313-L359
    [Test]
    public async Task TransactionCommitWorksUsingSendersAndReceiversFromSameClients(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Queues, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["a"]);
        var receiver = client.CreateReceiver(scope["a"]);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await receiver.CompleteMessageAsync(received, ct);
            await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "2" }, ct);
            transaction.Complete();
        });

        var lost = await Assert.That(async () => await receiver.CompleteMessageAsync(received, ct)).Throws<ServiceBusException>();
        await Assert.That(lost!.Reason).IsEqualTo(ServiceBusFailureReason.MessageLockLost);
        received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(received.MessageId).IsEqualTo("2");
        await receiver.CompleteMessageAsync(received, ct);

        // Outside of a transaction, the client can receive from another queue.
        await client.CreateSender(scope["b"]).SendMessageAsync(new ServiceBusMessage { MessageId = "3" }, ct);
        await Assert.That((await client.CreateReceiver(scope["b"]).ReceiveMessageAsync(cancellationToken: ct)).MessageId).IsEqualTo("3");
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L361-L427
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task CanUseSameSenderBothWithinAndOutsideTransactionSimultaneously(bool transactionFirst, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Queues, ct);
        await using var client = broker.CreateClient();
        var senderA = client.CreateSender(scope["a"]);
        var senderB = client.CreateSender(scope["b"]);
        var receiver = client.CreateReceiver(scope["a"]);
        await senderA.SendMessageAsync(new ServiceBusMessage { MessageId = "first" }, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);
        var isStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await Task.WhenAll(SendWithTransactionAsync(), SendWithoutTransactionAsync());

        await Assert.That(await PeekAsync(scope["a"], ct)).IsEquivalentTo(["inside", "inside", "outside"]);
        await Assert.That(await PeekAsync(scope["b"], ct)).IsEquivalentTo(["outside"]);

        async Task SendWithTransactionAsync()
        {
            await SdkTransaction.RunAsync(async transaction =>
            {
                if (!transactionFirst)
                {
                    await isStarted.Task.WaitAsync(ct);
                }

                await receiver.CompleteMessageAsync(received, ct);
                if (transactionFirst)
                {
                    isStarted.SetResult();
                }

                await senderA.SendMessageAsync(new ServiceBusMessage { MessageId = "inside" }, ct);
                await senderA.SendMessageAsync(new ServiceBusMessage { MessageId = "inside" }, ct);
                transaction.Complete();
            });
        }

        async Task SendWithoutTransactionAsync()
        {
            if (transactionFirst)
            {
                await isStarted.Task.WaitAsync(ct);
            }

            await Assert.That(Transaction.Current).IsNull();
            await senderA.SendMessageAsync(new ServiceBusMessage { MessageId = "outside" }, ct);
            if (!transactionFirst)
            {
                isStarted.SetResult();
            }

            await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "outside" }, ct);
        }
    }

    // The original only expects the exception. The SDK can miss it, so this looks at the queue.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L429-L457
    [Test]
    public async Task TransactionCommitThrowsUsingDifferentClientsToSameEntity(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var other = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        var receiver = other.CreateReceiver(scope["queue"]);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await receiver.CompleteMessageAsync(received, ct);
            await SendRefusedAsync(sender, ct);
            transaction.Complete();
        });

        await Assert.That(await PeekAsync(scope["queue"], ct)).IsEmpty();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L459-L493
    [Test]
    public async Task TransactionRollbackWorksAcrossClientsUsingSameConnectionToSameEntity(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        var sender = client.CreateSender(scope["queue"]);
        var receiver = client.CreateReceiver(scope["queue"]);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var received = await receiver.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async _ =>
        {
            await receiver.CompleteMessageAsync(received, ct);
            await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "2" }, ct);
        });

        await UntilRolledBackAsync(() => receiver.CompleteMessageAsync(received, ct), ct);
        await Assert.That(await PeekAsync(scope["queue"], ct)).IsEmpty();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L495-L544
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossEntityTransactionReceivesFirst(bool enableSessions, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(enableSessions ? SessionQueuesAndTopic : QueuesAndTopic, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        await plain.CreateSender(scope["a"]).SendMessageAsync(CreateMessage("1", enableSessions), ct);
        await using var receiverA = await CreateReceiverAsync(client, scope["a"], enableSessions, ct);
        var received = await receiverA.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await receiverA.CompleteMessageAsync(received, ct);
            await client.CreateSender(scope["b"]).SendMessageAsync(CreateMessage("2", enableSessions), ct);
            await client.CreateSender(scope["c"]).SendMessageAsync(CreateMessage("3", enableSessions), ct);
            transaction.Complete();
        });

        await Assert.That(await PeekAsync(scope["a"], ct)).IsEmpty();
        await UntilArrivedAsync(["2"], scope["b"], ct);
        await UntilArrivedAsync(["3"], scope["c"], ct, "sub");
    }

    // One test for a queue and one for a subscription, as in the original.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L546-L660
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossEntityTransactionReceivesFirstRollback(bool isSubscription, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(isSubscription ? TopicAndQueues : QueuesAndTopic, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        var receiverA = isSubscription ? client.CreateReceiver(scope["a"], "sub") : client.CreateReceiver(scope["a"]);
        var senderB = client.CreateSender(scope["b"]);
        var senderC = client.CreateSender(scope["c"]);
        await plain.CreateSender(scope["a"]).SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var received = await receiverA.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async _ =>
        {
            await receiverA.CompleteMessageAsync(received, ct);
            await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "rolled back" }, ct);
            await senderC.SendMessageAsync(new ServiceBusMessage { MessageId = "rolled back" }, ct);
        });

        await UntilRolledBackAsync(() => receiverA.AbandonMessageAsync(received, cancellationToken: ct), ct);
        received = await receiverA.ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That((received.MessageId, received.DeliveryCount)).IsEqualTo(("1", 2));

        await SdkTransaction.RunAsync(async transaction =>
        {
            await receiverA.CompleteMessageAsync(received, ct);
            await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "committed" }, ct);
            await senderC.SendMessageAsync(new ServiceBusMessage { MessageId = "committed" }, ct);
            transaction.Complete();
        });

        // Messages take the same way in order, so the first ones would have arrived before these.
        await UntilArrivedAsync(["committed"], scope["b"], ct);
        await UntilArrivedAsync(["committed"], scope["c"], ct, isSubscription ? null : "sub");
        await Assert.That(await PeekAsync(scope["a"], ct, isSubscription ? "sub" : null)).IsEmpty();
    }

    // The original ends after the sends.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L662-L679
    [Test]
    public async Task CrossEntityTransactionFirstOperationTransacted(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Queues, ct);
        await using var client = CreateCrossEntityClient();
        var senderA = client.CreateSender(scope["a"]);
        var senderB = client.CreateSender(scope["b"]);

        foreach (var commits in (bool[])[false, true])
        {
            await SdkTransaction.RunAsync(async transaction =>
            {
                await senderA.SendMessageAsync(new ServiceBusMessage { MessageId = $"{commits}" }, ct);
                await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = $"{commits}" }, ct);
                if (commits)
                {
                    transaction.Complete();
                }
            });
        }

        await UntilArrivedAsync(["True"], scope["a"], ct);
        await UntilArrivedAsync(["True"], scope["b"], ct);
    }

    // The original has the case without sessions only for partitioned queues. CrossEntityTransactionSendsFirstRollback has the
    // same steps for other ones.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L681-L772
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossEntityTransactionSendsFirst(bool enableSessions, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(enableSessions ? SessionQueues : Queues, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        var senderA = plain.CreateSender(scope["a"]);
        var senderB = client.CreateSender(scope["b"]);

        // Messages go via B, because it is the first entity.
        await senderB.SendMessageAsync(CreateMessage("1", enableSessions), ct);
        await senderA.SendMessageAsync(CreateMessage("2", enableSessions), ct);

        // So the client cannot receive from A. The SDK then opens a new AMQP session, in which B is the first entity again.
        await Assert.That(async () =>
        {
            await using var receiverA = await CreateReceiverAsync(client, scope["a"], enableSessions, ct);
            await receiverA.ReceiveMessageAsync(cancellationToken: ct);
        }).Throws<InvalidOperationException>();
        await using var receiverB = await CreateReceiverAsync(client, scope["b"], enableSessions, ct);
        var received = await receiverB.ReceiveMessageAsync(cancellationToken: ct);

        await SdkTransaction.RunAsync(async transaction =>
        {
            await receiverB.CompleteMessageAsync(received, ct);
            await client.CreateSender(scope["c"]).SendMessageAsync(CreateMessage("3", enableSessions), ct);
            transaction.Complete();
        });

        await UntilArrivedAsync(["3"], scope["c"], ct);
        await Assert.That(await PeekAsync(scope["b"], ct)).IsEmpty();

        await senderB.SendMessageAsync(CreateMessage("4", enableSessions), ct);
        ServiceBusReceivedMessage? second = null;
        await SdkTransaction.RunAsync(async transaction =>
        {
            // Only once, because the message stays locked when the transaction does not start.
            second ??= await receiverB.ReceiveMessageAsync(cancellationToken: ct);
            await receiverB.CompleteMessageAsync(second, ct);

            // The transaction belongs to the connection of the other client.
            await SendRefusedAsync(senderA, ct, enableSessions);
            transaction.Complete();
        });

        await Assert.That(await PeekAsync(scope["b"], ct)).IsEmpty();
        await Assert.That(await PeekAsync(scope["a"], ct)).IsEquivalentTo(["2"]);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L774-L843
    [Test]
    public async Task CrossEntityTransactionSendsFirstRollback(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Queues, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        var senderA = plain.CreateSender(scope["a"]);
        var senderB = client.CreateSender(scope["b"]);
        var senderC = client.CreateSender(scope["c"]);
        var receiverB = client.CreateReceiver(scope["b"]);
        await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        await Assert.That(async () => await client.CreateReceiver(scope["a"]).ReceiveMessageAsync(cancellationToken: ct))
            .Throws<InvalidOperationException>();
        var received = await receiverB.ReceiveMessageAsync(cancellationToken: ct);

        // The scope is complete, but not the transaction that it belongs to.
        await SdkTransaction.UntilStartedAsync(async () =>
        {
            using var outer = new CommittableTransaction();
            using (var transaction = new TransactionScope(outer, TransactionScopeAsyncFlowOption.Enabled))
            {
                await receiverB.CompleteMessageAsync(received, ct);
                await senderC.SendMessageAsync(new ServiceBusMessage { MessageId = "rolled back" }, ct);
                transaction.Complete();
            }

            outer.Rollback();
        });
        await UntilRolledBackAsync(() => receiverB.AbandonMessageAsync(received, cancellationToken: ct), ct);

        ServiceBusReceivedMessage? second = null;
        await SdkTransaction.RunAsync(async transaction =>
        {
            // Only once, because the message stays locked when the transaction does not start.
            second ??= await receiverB.ReceiveMessageAsync(cancellationToken: ct);
            await receiverB.CompleteMessageAsync(second, ct);
            await SendRefusedAsync(senderA, ct);
            await senderC.SendMessageAsync(new ServiceBusMessage { MessageId = "committed" }, ct);
            transaction.Complete();
        });

        await UntilArrivedAsync(["committed"], scope["c"], ct);
        await Assert.That(await PeekAsync(scope["b"], ct)).IsEmpty();
        await Assert.That(await PeekAsync(scope["a"], ct)).IsEmpty();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L845-L939
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossEntityTransactionProcessor(bool commits, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Queues, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        await plain.CreateSender(scope["a"]).SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        var senderB = client.CreateSender(scope["b"]);
        var senderC = client.CreateSender(scope["c"]);
        await using var processor = client.CreateProcessor(
            scope["a"], new ServiceBusProcessorOptions { AutoCompleteMessages = false });
        var errors = new ProcessorErrors();
        var isDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            // The second delivery is the one after the rollback. It always commits.
            var isLast = commits || args.Message.DeliveryCount > 1;
            await SdkTransaction.RunAsync(async transaction =>
            {
                await args.CompleteMessageAsync(args.Message, ct);
                await senderB.SendMessageAsync(new ServiceBusMessage { MessageId = $"{args.Message.DeliveryCount}" }, ct);
                await senderC.SendMessageAsync(new ServiceBusMessage { MessageId = $"{args.Message.DeliveryCount}" }, ct);
                if (isLast)
                {
                    transaction.Complete();
                }
            });

            if (isLast)
            {
                isDone.TrySetResult();
            }
            else
            {
                await UntilRolledBackAsync(() => args.AbandonMessageAsync(args.Message, cancellationToken: ct), ct);
            }
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(isDone.Task, ct);
        await processor.StopProcessingAsync(ct);

        var expected = commits ? "1" : "2";
        await UntilArrivedAsync([expected], scope["b"], ct);
        await UntilArrivedAsync([expected], scope["c"], ct);
        await Assert.That(await PeekAsync(scope["a"], ct)).IsEmpty();
        await errors.AssertNoneAsync();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L941-L1033
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossEntityTransactionSessionProcessor(bool commits, CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(SessionQueues, ct);
        await using var client = CreateCrossEntityClient();
        await using var plain = broker.CreateClient();
        await plain.CreateSender(scope["a"]).SendMessageAsync(CreateMessage("1", hasSession: true), ct);
        var senderB = client.CreateSender(scope["b"]);
        var senderC = client.CreateSender(scope["c"]);
        await using var processor = client.CreateSessionProcessor(
            scope["a"], new ServiceBusSessionProcessorOptions { AutoCompleteMessages = false });
        var errors = new ProcessorErrors();
        var isDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        processor.ProcessErrorAsync += errors.OnErrorAsync;
        processor.ProcessMessageAsync += async args =>
        {
            await SdkTransaction.RunAsync(async transaction =>
            {
                await args.CompleteMessageAsync(args.Message, ct);
                await senderB.SendMessageAsync(CreateMessage("2", hasSession: true), ct);
                await senderC.SendMessageAsync(CreateMessage("2", hasSession: true), ct);
                if (commits)
                {
                    transaction.Complete();
                }
            });

            isDone.TrySetResult();
        };

        await processor.StartProcessingAsync(ct);
        await errors.WaitAsync(isDone.Task, ct);

        // This closes the link of the session too, so that the session is free.
        await processor.CloseAsync(ct);

        if (commits)
        {
            await UntilArrivedAsync(["2"], scope["b"], ct);
            await UntilArrivedAsync(["2"], scope["c"], ct);
            await Assert.That(await PeekAsync(scope["a"], ct)).IsEmpty();
        }
        else
        {
            await using var receiver = await plain.AcceptNextSessionAsync(scope["a"], cancellationToken: ct);
            await Assert.That((await receiver.ReceiveMessageAsync(cancellationToken: ct)).MessageId).IsEqualTo("1");
            await AssertNothingElseArrivesAsync(senderB, scope["b"], ct);
            await AssertNothingElseArrivesAsync(senderC, scope["c"], ct);
        }

        await errors.AssertNoneAsync();
    }

    private static ServiceBusMessage CreateMessage(string id, bool hasSession = false) =>
        new($"body of {id}") { MessageId = id, SessionId = hasSession ? "session" : null };

    private static async Task<ServiceBusReceiver> CreateReceiverAsync(
        ServiceBusClient client, string queue, bool hasSession, CancellationToken ct) =>
        hasSession ? await client.AcceptNextSessionAsync(queue, cancellationToken: ct) : client.CreateReceiver(queue);

    /// <summary>
    /// Sends a message that the server refuses, so that it does not become part of the transaction. The SDK normally throws. It can
    /// also report the message as sent, see "Limitations of the SDKs" in docs/compatibility.md, so the test checks the queue.
    /// </summary>
    private static async Task SendRefusedAsync(ServiceBusSender sender, CancellationToken ct, bool hasSession = false)
    {
        try
        {
            await sender.SendMessageAsync(CreateMessage("refused", hasSession), ct);
        }
        catch (ServiceBusException exception)
        {
            await Assert.That(exception.Reason).IsEqualTo(ServiceBusFailureReason.GeneralError);
        }
    }

    /// <summary>
    /// Repeats an operation until the rollback before it is over. Until then, the message still belongs to the transaction, and the
    /// server refuses the operation as not allowed.
    /// </summary>
    private static Task UntilRolledBackAsync(Func<Task> operation, CancellationToken ct) => Eventually.AssertAsync(
        async _ =>
        {
            try
            {
                await operation();
                return true;
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        },
        isOver => isOver, Deadline, ct);

    private ServiceBusClient CreateCrossEntityClient() => broker.CreateClient(new ServiceBusClientOptions
    {
        EnableCrossEntityTransactions = true,
        RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(15) },
    });

    /// <summary>Returns the ids of all messages, also of locked and scheduled ones. Not part of the current transaction.</summary>
    private async Task<IReadOnlyList<string>> PeekAsync(string entity, CancellationToken ct, string? subscription = null)
    {
        using var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using var client = broker.CreateClient();
        await using var receiver = subscription is null ? client.CreateReceiver(entity) : client.CreateReceiver(entity, subscription);
        return [.. (await receiver.PeekMessagesAsync(100, 0, ct)).Select(message => message.MessageId)];
    }

    /// <summary>Waits for messages that go via another entity, and checks that there are no others.</summary>
    private async Task UntilArrivedAsync(string[] ids, string entity, CancellationToken ct, string? subscription = null)
    {
        var messages = await Eventually.AssertAsync(
            token => PeekAsync(entity, token, subscription), found => found.Count >= ids.Length, Deadline, ct);
        await Assert.That(messages).IsEquivalentTo(ids);
    }

    /// <summary>
    /// Checks that a transaction left nothing behind: a message in a new transaction, on the same way, is the only one that arrives.
    /// </summary>
    private async Task AssertNothingElseArrivesAsync(ServiceBusSender sender, string entity, CancellationToken ct)
    {
        await SdkTransaction.RunAsync(async transaction =>
        {
            await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "last", SessionId = "last" }, ct);
            transaction.Complete();
        });

        await UntilArrivedAsync(["last"], entity, ct);
    }
}
