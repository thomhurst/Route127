// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs (TransactionalSendCommit,
//   TransactionalSendRollback, TransactionalSendMultipleSessions, TransactionalSendMultipleSessionsRollback,
//   TransactionalCancelScheduleRollback, TransactionalSendAndReceiveSubscription, TransactionalCompleteRollback,
//   TransactionRollbackWorksAcrossClientsUsingSameConnectionToSameEntity, CrossEntityTransactionReceivesFirst,
//   CrossEntityTransactionReceivesFirstRollback, CrossEntityTransactionReceivesFirstRollbackSubscription)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-java at 42eb155efac0f9c8d36eedc7357862382b5fb71d
//   sdk/servicebus/azure-messaging-servicebus/src/test/java/com/azure/messaging/servicebus/
//   ServiceBusReceiverAsyncClientIntegrationTest.java (transactionSendReceiveAndCommit)
//   ServiceBusReceiverClientIntegrationTest.java (transactionMessageAndSettle)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>Live tests of the SDKs, as calls to the broker. The broker does what they wait for before it returns.</summary>
public class SdkTransactionTests
{
    [Test]
    [Arguments(false, true)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(true, false)]
    public async Task Transactional_send(bool requiresSession, bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue(change: queue => queue with { RequiresSession = requiresSession });
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "message", new SendOptions { SessionId = requiresSession ? "sessionId" : null });
        fixture.End(transaction, commits);

        var received = await ReceiveAsync(queue, requiresSession ? "sessionId" : null);

        await Assert.That(received.Select(ForwardingFixture.GetBody)).IsEquivalentTo(commits ? (string[])["message"] : []);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Transactional_send_to_several_sessions(bool commits)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue(change: queue => queue with { RequiresSession = true });
        var now = fixture.Broker.Clock.GetUtcNow();
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "1", new SendOptions { SessionId = "session1" });
        fixture.Send("queue", transaction, "2", new SendOptions
        {
            SessionId = "session2", ScheduledEnqueueTime = commits ? now : now.AddMinutes(1),
        });
        fixture.End(transaction, commits);

        foreach (var expected in commits ? (string[])["1", "2"] : [])
        {
            var held = BrokerFixture.Require(await queue.Sessions!.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None));
            var delivery = Receive(queue, held).Single();
            await Assert.That(ForwardingFixture.GetBody(delivery)).IsEqualTo(expected);
            await Assert.That(TransactionFixture.Settle(queue, delivery, null)).IsEqualTo(BrokerErrorCode.None);
        }

        await Assert.That((await queue.Sessions!.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None)).Error.Code)
            .IsEqualTo(BrokerErrorCode.Timeout);
    }

    [Test]
    public async Task Rolled_back_cancel_keeps_the_scheduled_message()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var number = fixture.Send(
            "queue", null, options: new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1) });
        var transaction = fixture.Begin();
        BrokerFixture.Require(queue.CancelScheduled([number], transaction));

        fixture.End(transaction, commits: false);

        await Assert.That(ForwardingFixture.Peek(queue).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Send_to_a_topic_and_complete_from_its_subscription()
    {
        var fixture = new TransactionFixture();
        var subscription = fixture.Entities.Subscribe("topic", "sub");
        var received = fixture.SendAndLock(subscription, "topic");
        var transaction = fixture.Begin();
        fixture.Send("topic", transaction, "next");
        await Assert.That(TransactionFixture.Settle(subscription, received, transaction)).IsEqualTo(BrokerErrorCode.None);
        fixture.End(transaction, commits: true);

        var next = TransactionFixture.Lock(subscription, max: 2).Single();

        await Assert.That(ForwardingFixture.GetBody(next)).IsEqualTo("next");
        await Assert.That(TransactionFixture.Settle(subscription, next, null)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    [Arguments(false, true)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    [Arguments(true, false)]
    public async Task Rolled_back_completion_of_a_deferred_message_can_be_repeated(bool requiresSession, bool inTransaction)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue(change: queue => queue with { RequiresSession = requiresSession });
        var sessionId = requiresSession ? "sessionId" : null;
        fixture.Send("queue", null, options: new SendOptions { SessionId = sessionId });
        var received = (await ReceiveAsync(queue, sessionId)).Single();
        await Assert.That(TransactionFixture.Settle(queue, received, null, SettlementKind.Defer)).IsEqualTo(BrokerErrorCode.None);
        var deferred = new OutgoingDelivery[1];
        BrokerFixture.Require(queue.ReceiveBySequenceNumber([received.SequenceNumber], ReceiveMode.PeekLock, sessionId, deferred).Error);

        var transaction = fixture.Begin();
        await Assert.That(TransactionFixture.Settle(queue, deferred[0], transaction)).IsEqualTo(BrokerErrorCode.None);
        fixture.End(transaction, commits: false);

        var second = inTransaction ? fixture.Begin() : null;
        await Assert.That(TransactionFixture.Settle(queue, deferred[0], second)).IsEqualTo(BrokerErrorCode.None);
        if (second is not null)
        {
            fixture.End(second, commits: true);
        }

        await Assert.That(TransactionFixture.Settle(queue, deferred[0], null)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(ForwardingFixture.Peek(queue)).IsEmpty();
    }

    [Test]
    public async Task Rollback_undoes_a_completion_and_a_send_of_the_same_connection()
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var received = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        TransactionFixture.Settle(queue, received, transaction);
        fixture.Send("queue", transaction, "2");
        fixture.End(transaction, commits: false);

        await Assert.That(TransactionFixture.Settle(queue, received, null)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(TransactionFixture.Lock(queue)).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Cross_entity_transaction_that_receives_first(bool fromSubscription)
    {
        var fixture = new TransactionFixture();
        var source = fromSubscription ? fixture.Entities.Subscribe("a", "sub") : fixture.CreateQueue("a");
        var queue = fixture.CreateQueue("b");
        var subscription = fixture.Entities.Subscribe("c", "sub");
        var via = fromSubscription ? "a" : source.Path;
        fixture.Send("a", null);

        foreach (var commits in (bool[])[false, true])
        {
            var received = TransactionFixture.Lock(source).Single();
            var transaction = fixture.Begin();
            await Assert.That(TransactionFixture.Settle(source, received, transaction)).IsEqualTo(BrokerErrorCode.None);
            fixture.SendVia(via, "b", transaction);
            fixture.SendVia(via, "c", transaction);
            fixture.End(transaction, commits);
            fixture.Entities.Forward();

            await Assert.That(ForwardingFixture.Peek(source).Length).IsEqualTo(commits ? 0 : 1);
            await Assert.That(ForwardingFixture.Peek(queue).Length).IsEqualTo(commits ? 1 : 0);
            await Assert.That(ForwardingFixture.Peek(subscription).Length).IsEqualTo(commits ? 1 : 0);
            if (!commits)
            {
                await Assert.That(TransactionFixture.Settle(source, received, null, SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);
            }
        }
    }

    [Test]
    [Arguments(SettlementKind.Complete)]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.DeadLetter)]
    [Arguments(SettlementKind.Defer)]
    public async Task Send_and_settle_in_one_transaction(SettlementKind kind)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var received = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        fixture.Send("queue", transaction, "sent");
        await Assert.That(queue.Settle(
            received.LockToken,
            new Settlement(kind) { DeadLetterReason = kind == SettlementKind.DeadLetter ? "testing" : null },
            transaction).IsSuccess).IsTrue();

        fixture.End(transaction, commits: true);

        await Assert.That(TransactionFixture.Bodies(queue)).IsEquivalentTo(
            kind is SettlementKind.Complete or SettlementKind.DeadLetter ? (string[])["sent"] : ["body", "sent"]);
        await Assert.That(ForwardingFixture.Peek(queue.DeadLetterQueue!).Select(message => fixture.Entities.GetReason(message).Reason!))
            .IsEquivalentTo(kind == SettlementKind.DeadLetter ? (string[])["testing"] : []);
    }

    private static async Task<OutgoingDelivery[]> ReceiveAsync(MessageEntity queue, string? sessionId) => sessionId is null
        ? TransactionFixture.Lock(queue)
        : Receive(queue, BrokerFixture.Require(await queue.Sessions!.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None)));

    private static OutgoingDelivery[] Receive(MessageEntity queue, ISessionLock held)
    {
        var sink = new RecordingDeliverySink();
        BrokerFixture.Require(queue.AddConsumer(sink, new ConsumerOptions(ReceiveMode.PeekLock, held))).UpdateCredit(1, drain: false);

        return [.. sink.Deliveries];
    }
}
