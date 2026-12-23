using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Transactions with one operation each, as the protocol layer calls them: begin, send or complete, and commit. All of them use
/// the same stored message, so the results leave out the message itself.
/// </summary>
public class TransactionBenchmarks
{
    /// <summary>The transactions of one call.</summary>
    private const int Transactions = 16;

    /// <summary>
    /// The transactions of one call that sends via another entity. Enough that the start of a sleeping thread for the forwarder
    /// is a small part of the time.
    /// </summary>
    private const int Transfers = 512;

    // Stands for the connection of the client.
    private readonly object _owner = new();
    private readonly EncodedMessage _message = new(SampleMessage.Encode(), default);
    private readonly CountingSink _counter = new();
    private readonly LockTokenSink _locks = new(Transactions);
    private ITransactionManager _transactions = null!;
    private IMessageEntity _queue = null!;
    private IConsumer _consumer = null!;

    [GlobalSetup(Target = nameof(SendAndCommit))]
    public void OpenSend() => Open("queue", _counter, ReceiveMode.ReceiveAndDelete, uint.MaxValue);

    [GlobalSetup(Target = nameof(CompleteAndCommit))]
    public void OpenComplete() => Open("queue", _locks, ReceiveMode.PeekLock, credit: 0);

    [GlobalSetup(Target = nameof(SendViaAndCommit))]
    public void OpenSendVia() => Open("destination", _counter, ReceiveMode.ReceiveAndDelete, uint.MaxValue);

    /// <summary>The commit delivers the message to a receiver, which takes it at once.</summary>
    [Benchmark(OperationsPerInvoke = Transactions)]
    public void SendAndCommit()
    {
        _counter.Count = 0;
        for (var i = 0; i < Transactions; i++)
        {
            var transaction = Begin();
            Check(_queue.Enqueue(_message, new SendOptions(), transaction).Error);
            Commit(transaction);
        }

        CheckDelivered(_counter.Count);
    }

    /// <summary>
    /// Includes the send and the delivery of the message, without a transaction. <see cref="QueueBenchmarks.SendLockAndComplete"/>
    /// does the same without any transaction.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Transactions)]
    public void CompleteAndCommit()
    {
        _locks.Count = 0;
        _consumer.UpdateCredit(Transactions, drain: false);
        for (var i = 0; i < Transactions; i++)
        {
            Check(_queue.Enqueue(_message, new SendOptions()).Error);
        }

        CheckDelivered(_locks.Count);
        foreach (var token in _locks.Tokens)
        {
            var transaction = Begin();
            Check(_queue.Settle(token, new Settlement(SettlementKind.Complete), transaction));
            Commit(transaction);
        }
    }

    /// <summary>
    /// The forwarder delivers the messages on the thread pool while the next transactions commit. The call ends when the receiver of
    /// the destination has all of them.
    /// </summary>
    [Benchmark(OperationsPerInvoke = Transfers)]
    public void SendViaAndCommit()
    {
        _counter.Count = 0;
        for (var i = 0; i < Transfers; i++)
        {
            var transaction = Begin();
            Check(_queue.EnqueueTransfer("destination", _message, new SendOptions(), transaction).Error);
            Commit(transaction);
        }

        Waiting.Until(_counter, static counter => counter.Count >= Transfers);
    }

    private void Open(string receiveFrom, IDeliverySink sink, ReceiveMode mode, uint credit)
    {
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);
        var broker = new Azure.Broker.Broker(clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());
        Check(broker.Namespace.CreateQueue(new QueueDescription("queue")).Error);
        Check(broker.Namespace.CreateQueue(new QueueDescription("destination")).Error);
        _transactions = broker.Transactions;
        _queue = Get(broker, "queue");

        var consumer = Get(broker, receiveFrom).AddConsumer(sink, new ConsumerOptions(mode));
        Check(consumer.Error);
        _consumer = consumer.Value!;
        _consumer.UpdateCredit(credit, drain: false);
    }

    private static IMessageEntity Get(Azure.Broker.Broker broker, string path) =>
        broker.TryGetEntity(path, out var entity) ? entity : throw new InvalidOperationException($"There is no entity {path}.");

    private IBrokerTransaction Begin()
    {
        var transaction = _transactions.Begin(_owner);
        Check(transaction.Error);

        return transaction.Value!;
    }

    private void Commit(IBrokerTransaction transaction) => Check(_transactions.Discharge(transaction, fail: false));

    private static void CheckDelivered(int count)
    {
        if (count != Transactions)
        {
            throw new InvalidOperationException($"{count} of {Transactions} messages were delivered.");
        }
    }

    private static void Check(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException($"The broker refused an operation: {error}");
        }
    }
}
