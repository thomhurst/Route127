using Microsoft.Extensions.Logging;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>A broker with one client that uses transactions, and short forms of the calls that most tests make.</summary>
internal sealed class TransactionFixture(
    bool runForwarders = false, IRuleCompiler? ruleCompiler = null, long memoryBudgetInBytes = long.MaxValue,
    ILogger? logger = null)
{
    public ForwardingFixture Entities { get; } = new(runForwarders, ruleCompiler, memoryBudgetInBytes, logger: logger);

    public BrokerFixture Broker => Entities.Broker;

    public INamespaceManager Namespace => Broker.Namespace;

    public TransactionManager Transactions => (TransactionManager)Broker.Broker.Transactions;

    /// <summary>The object that stands for the connection of the client.</summary>
    public object Owner { get; } = new();

    public MessageEntity CreateQueue(string name = "queue", Func<QueueDescription, QueueDescription>? change = null)
    {
        var description = new QueueDescription(name) { LockDuration = TimeSpan.FromMinutes(1) };

        return Entities.CreateQueue(change?.Invoke(description) ?? description);
    }

    public IBrokerTransaction Begin() => Begin(Owner);

    public IBrokerTransaction Begin(object owner) => BrokerFixture.Require(Transactions.Begin(owner));

    public BrokerErrorCode Commit(IBrokerTransaction transaction) => Transactions.Discharge(transaction, fail: false).Code;

    public BrokerErrorCode Rollback(IBrokerTransaction transaction) => Transactions.Discharge(transaction, fail: true).Code;

    /// <summary>Ends a transaction, which must succeed.</summary>
    public void End(IBrokerTransaction transaction, bool commits) => BrokerFixture.Require(Transactions.Discharge(transaction, !commits));

    /// <summary>Sends a message, which must succeed, and returns its number.</summary>
    public long Send(string path, IBrokerTransaction? transaction, string body = "body", SendOptions options = default)
    {
        var result = Broker.GetEntity(path).Enqueue(TestMessages.CreateText(body), options, transaction);
        BrokerFixture.Require(result.Error);

        return result.SequenceNumber;
    }

    public void SendVia(string via, string destination, IBrokerTransaction transaction, string body = "body") => BrokerFixture.Require(
        Broker.GetEntity(via).EnqueueTransfer(destination, TestMessages.CreateText(body), default, transaction).Error);

    /// <summary>Receives messages in peek-lock with a consumer that is closed afterwards. The messages stay locked.</summary>
    public static OutgoingDelivery[] Lock(MessageEntity entity, uint max = 1)
    {
        var (sink, consumer) = BrokerFixture.Receive(entity, max, ReceiveMode.PeekLock);
        consumer.Close();

        return [.. sink.Deliveries];
    }

    /// <summary>Sends one message to a queue, or to the topic of a subscription, and receives it in peek-lock.</summary>
    public OutgoingDelivery SendAndLock(MessageEntity entity, string? path = null)
    {
        Send(path ?? entity.Path, null);

        return Lock(entity).Single();
    }

    public static BrokerErrorCode Settle(
        MessageEntity entity, in OutgoingDelivery delivery, IBrokerTransaction? transaction, SettlementKind kind = SettlementKind.Complete) =>
        entity.Settle(delivery.LockToken, new Settlement(kind), transaction).Code;

    public static string[] Bodies(MessageEntity entity) => ForwardingFixture.PeekBodies(entity);

    public void Advance(TimeSpan time) => Broker.Clock.Advance(time);
}
