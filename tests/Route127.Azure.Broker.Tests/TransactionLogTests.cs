using Microsoft.Extensions.Logging;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>What transactions log, and that they do so without a lock.</summary>
public class TransactionLogTests
{
    private readonly RecordingLogger _logger = new();
    private int _callsUnderLock;

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Dead_lettering_is_logged_after_the_commit_without_the_reason_of_the_client(bool commits)
    {
        var fixture = new TransactionFixture(logger: _logger);
        var queue = fixture.CreateQueue();
        var locked = fixture.SendAndLock(queue);
        var transaction = fixture.Begin();
        _logger.Logging = () => CountIfLocked(transaction, queue, queue.DeadLetterQueue!);
        var settlement = new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "secret", DeadLetterDescription = "secret" };
        BrokerFixture.Require(queue.Settle(locked.LockToken, settlement, transaction));
        await Assert.That(_logger.GetTexts(LogLevel.Debug)).IsEmpty();

        fixture.End(transaction, commits);

        await Assert.That(_callsUnderLock).IsEqualTo(0);
        var texts = _logger.GetTexts(LogLevel.Debug);
        await Assert.That(texts.Length).IsEqualTo(commits ? 1 : 0);
        if (commits)
        {
            await Assert.That(texts[0]).StartsWith("Moved message 1 of queue to its dead-letter queue: a receiver asked for it.");
            await Assert.That(texts[0]).DoesNotContain("secret");
        }
    }

    [Test]
    [Arguments("queue", "queue")]
    [Arguments("topic", "topic/Subscriptions/sub")]
    public async Task Messages_that_a_commit_dead_letters_at_once_are_logged(string path, string store)
    {
        var fixture = new TransactionFixture(logger: _logger);
        fixture.CreateQueue();
        fixture.Entities.Subscribe("topic", "sub");
        var entity = fixture.Entities.Get(store);
        var large = TestMessages.Create(applicationProperties: new byte[DeadLettering.MaxHeaderSize + 1]);
        var transaction = fixture.Begin();
        _logger.Logging = () => CountIfLocked(transaction, entity, entity.DeadLetterQueue!);
        for (var i = 0; i < 2; i++)
        {
            BrokerFixture.Require(fixture.Broker.GetEntity(path).Enqueue(large, default, transaction).Error);
        }

        fixture.Send(path, transaction);
        await Assert.That(_logger.GetTexts(LogLevel.Debug)).IsEmpty();

        fixture.End(transaction, commits: true);

        await Assert.That(_logger.GetTexts(LogLevel.Debug).Single()).StartsWith($"Stored 2 messages for {store} directly in its dead-letter queue.");
        await Assert.That(_callsUnderLock).IsEqualTo(0);
    }

    [Test]
    [Arguments("queue", false)]
    [Arguments("queue", true)]
    [Arguments("topic", false)]
    [Arguments("topic", true)]
    public async Task Full_entity_is_a_warning(string path, bool isVia)
    {
        var fixture = new TransactionFixture(logger: _logger);
        fixture.CreateQueue();
        fixture.CreateQueue("other");
        fixture.Entities.Subscribe("topic", "sub");
        var entity = fixture.Broker.GetEntity(path);
        var transaction = fixture.Begin();
        _logger.Logging = () => CountIfLocked(transaction, entity);

        // As if the entity held this many bytes, without storing them.
        ((ITransactionTarget)entity).Size.Add(1L << 40, 0);
        var message = TestMessages.CreateText();
        var error = isVia
            ? entity.EnqueueTransfer("other", message, default, transaction).Error
            : entity.Enqueue(message, default, transaction).Error;

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(_logger.GetTexts(LogLevel.Warning).Single()).StartsWith($"{path} is full and refuses messages.");
        await Assert.That(_callsUnderLock).IsEqualTo(0);
    }

    // It has the same error code as a full entity.
    [Test]
    [Arguments("queue")]
    [Arguments("topic")]
    public async Task Too_many_messages_in_a_transaction_do_not_log_that_the_entity_is_full(string path)
    {
        var fixture = new TransactionFixture(logger: _logger);
        fixture.CreateQueue();
        fixture.Entities.Subscribe("topic", "sub");
        var transaction = fixture.Begin();
        for (var i = 0; i < BrokerTransaction.MaxMessages; i++)
        {
            fixture.Send(path, transaction);
        }

        var error = fixture.Broker.GetEntity(path).Enqueue(TestMessages.CreateText(), default, transaction).Error;

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(_logger.GetTexts(LogLevel.Warning)).IsEmpty();
    }

    // To log a refusal, the broker reads the connection clock, whose timers a test can run at that moment.
    [Test]
    [Arguments("send")]
    [Arguments("via")]
    [Arguments("cancel")]
    [Arguments("state")]
    public async Task Refusal_reads_the_clock_without_a_lock(string operation)
    {
        var fixture = new TransactionFixture(memoryBudgetInBytes: 10_000, logger: _logger);
        var queue = fixture.CreateQueue(change: queue => queue with { RequiresSession = operation == "state" });
        fixture.CreateQueue("other");
        var number = fixture.Send("queue", null, options: new SendOptions
        {
            SessionId = "session", ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddMinutes(1),
        });
        var held = operation == "state"
            ? (await queue.Sessions!.AcceptAsync("session", TimeSpan.Zero, CancellationToken.None)).Value
            : null;
        var transaction = fixture.Begin();
        fixture.Broker.Memory.Add(10_000);
        var reads = 0;
        fixture.Broker.ConnectionTimers.OnGetTimestamp = () =>
        {
            reads++;
            CountIfLocked(transaction, queue);
        };

        var error = operation switch
        {
            "send" => queue.Enqueue(TestMessages.CreateText(), default, transaction).Error,
            "via" => queue.EnqueueTransfer("other", TestMessages.CreateText(), default, transaction).Error,
            "cancel" => queue.CancelScheduled([number], transaction),
            _ => queue.Sessions!.SetState("session", new byte[10], held, transaction),
        };

        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ServerBusy);
        await Assert.That(reads).IsGreaterThan(0);
        await Assert.That(_callsUnderLock).IsEqualTo(0);
    }

    /// <summary>Called when something is logged or a clock is read, which must not happen under one of these locks.</summary>
    private void CountIfLocked(IBrokerTransaction transaction, params IMessageEntity[] entities)
    {
        if (((BrokerTransaction)transaction).SyncRoot.IsHeldByCurrentThread
            || entities.Any(entity => ((ITransactionTarget)entity).SyncRoot.IsHeldByCurrentThread))
        {
            _callsUnderLock++;
        }
    }
}
