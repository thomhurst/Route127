using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class MessageEntityTests
{
    [Test]
    public async Task Enqueued_time_comes_from_the_broker_clock_in_whole_milliseconds()
    {
        var fixture = new EntityFixture();
        var start = fixture.Clock.GetUtcNow();
        fixture.Clock.Advance(TimeSpan.FromTicks((7 * TimeSpan.TicksPerMillisecond) + 1234));

        fixture.Send();

        var peeked = fixture.Peek().Single();
        await Assert.That(peeked.EnqueuedTime).IsEqualTo(start.AddMilliseconds(7));
        await Assert.That(peeked.EnqueuedTime.Offset).IsEqualTo(TimeSpan.Zero);
    }

    [Test]
    public async Task Stored_message_is_not_copied()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText("shared");
        fixture.Send(message);
        var peeked = fixture.Peek().Single();
        var sink = new RecordingDeliverySink();

        fixture.AddConsumer(sink, credit: 1);

        await Assert.That(peeked.Message).IsSameReferenceAs(message);
        await Assert.That(sink.Deliveries.Single().Message).IsSameReferenceAs(message);
    }

    [Test]
    public async Task Refused_messages_use_no_sequence_number()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        var transaction = new FakeBrokerTransaction(this);
        var numbers = new long[2];

        var single = fixture.Entity.Enqueue(message, default, transaction);
        var batch = fixture.Entity.EnqueueBatch([new(message, default), new(message, default)], numbers, transaction);

        await Assert.That(single.Error.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(batch.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Send()).IsEqualTo(1);
    }

    // A message whose time has come is active at once, so it does not need a schedule.
    [Test]
    public async Task A_scheduled_time_that_is_not_in_the_future_changes_nothing()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        var now = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow() };
        var past = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(-1) };

        var single = fixture.Entity.Enqueue(message, now);
        var batch = fixture.Entity.EnqueueBatch([new(message, past)], new long[1]);

        await Assert.That(single.Error.IsSuccess).IsTrue();
        await Assert.That(batch.IsSuccess).IsTrue();
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L]);
    }

    [Test]
    public async Task Sequence_numbers_go_on_after_the_entity_becomes_empty()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        fixture.AddConsumer(new RecordingDeliverySink(), credit: 3);

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Send()).IsEqualTo(4);
    }

    [Test]
    public async Task Size_counts_the_bytes_of_stored_messages()
    {
        var fixture = new EntityFixture();
        fixture.Send("123");
        fixture.Send("45678");
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(8);

        fixture.AddConsumer(new RecordingDeliverySink(), credit: 1);

        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(5);
    }

    [Test]
    public async Task Batch_gets_consecutive_numbers_while_another_thread_enqueues()
    {
        const int Rounds = 2000;
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        var batches = new List<long[]>();
        var singles = new List<long>();
        using var start = new Barrier(2);

        await Task.WhenAll(
            Task.Run(() =>
            {
                EnqueueItem[] items = [.. Enumerable.Repeat(new EnqueueItem(message, default), 5)];
                start.SignalAndWait();
                for (var i = 0; i < Rounds; i++)
                {
                    var numbers = new long[items.Length];
                    fixture.Entity.EnqueueBatch(items, numbers);
                    batches.Add(numbers);
                }
            }),
            Task.Run(() =>
            {
                start.SignalAndWait();
                for (var i = 0; i < Rounds; i++)
                {
                    singles.Add(fixture.Send(message));
                }
            }));

        await Assert.That(batches.All(numbers => numbers.SequenceEqual(DeliveryExtensions.Range(numbers[0], numbers[0] + 4)))).IsTrue();
        await Assert.That(batches.SelectMany(numbers => numbers).Concat(singles).Order())
            .IsEquivalentTo(DeliveryExtensions.Range(1, Rounds * 6), CollectionOrdering.Matching);
    }

    [Test]
    public async Task Refused_batch_leaves_the_counts_the_size_and_the_next_number_unchanged()
    {
        var fixture = new EntityFixture();
        fixture.Send("123");
        var before = fixture.Entity.GetRuntimeInfo();
        var item = new EnqueueItem(TestMessages.CreateText(), default);
        var scheduled = item with { Options = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) } };
        var expiring = item with { Options = new SendOptions { TimeToLive = TimeSpan.FromHours(1) } };

        var error = fixture.Entity.EnqueueBatch([item, scheduled, expiring], new long[3], new FakeBrokerTransaction(this));

        await Assert.That(error.IsSuccess).IsFalse();
        await Assert.That(fixture.Entity.GetRuntimeInfo()).IsEqualTo(before);
        await Assert.That(fixture.Send()).IsEqualTo(2);
    }

    [Test]
    public async Task Batch_needs_room_for_all_numbers()
    {
        var fixture = new EntityFixture();
        var item = new EnqueueItem(TestMessages.CreateText(), default);

        await Assert.That(() => fixture.Entity.EnqueueBatch([item, item], new long[1])).Throws<ArgumentOutOfRangeException>();
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    [Test]
    [Arguments(long.MinValue, 1)]
    [Arguments(0, 1)]
    [Arguments(2, 5)]
    [Arguments(5, 5)]
    public async Task Peek_starts_at_the_number_or_the_next_higher_one(long from, long expected)
    {
        var fixture = new EntityFixture();
        LeaveOnly(fixture, 5, 1, 5);

        await Assert.That(fixture.Peek(from, max: 1).Numbers()).IsEquivalentTo([expected]);
    }

    [Test]
    public async Task Peek_finds_the_next_message_after_segments_that_are_gone()
    {
        var fixture = new EntityFixture();
        LeaveOnly(fixture, 5000, 1, 4500, 5000);

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 4500L, 5000L], CollectionOrdering.Matching);
        await Assert.That(fixture.Peek(from: 2000, max: 1).Numbers()).IsEquivalentTo([4500L]);
        await Assert.That(fixture.Peek(from: long.MaxValue)).IsEmpty();
    }

    [Test]
    public async Task Peek_returns_at_most_250_messages()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(300);

        await Assert.That(fixture.Peek(max: 300).Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 250), CollectionOrdering.Matching);
        await Assert.That(fixture.Peek(max: 0)).IsEmpty();
    }

    [Test]
    public async Task Peek_shows_a_locked_message_without_its_lock_and_changes_nothing()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        var consumer = fixture.AddConsumer(new RecordingDeliverySink(), credit: 1, ReceiveMode.PeekLock);

        var first = fixture.Peek();
        var second = fixture.Peek();

        await Assert.That(first).IsEquivalentTo(second, CollectionOrdering.Matching);
        await Assert.That(first.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(first[0].State).IsEqualTo(MessageState.Active);
        await Assert.That(first[0].LockToken).IsEqualTo(Guid.Empty);
        await Assert.That(first[0].LockedUntil).IsEqualTo(default);
        await Assert.That(first[0].DeliveryCount).IsEqualTo(0);
        consumer.Close();
    }

    [Test]
    public async Task Peek_cannot_name_a_session_on_an_entity_without_sessions()
    {
        var fixture = new EntityFixture();
        fixture.Send();

        var result = fixture.Entity.Peek(0, "session", new OutgoingDelivery[1]);
        var subqueue = fixture.DeadLetterQueue.Peek(0, "session", new OutgoingDelivery[1]);

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        await Assert.That(subqueue.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    [Test]
    public async Task Deleting_the_messages_of_one_session_is_refused()
    {
        var fixture = new EntityFixture();
        fixture.Send();

        await Assert.That(fixture.Entity.DeleteMessages(1, DateTimeOffset.MaxValue, "session").Error.Code)
            .IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task Transaction_of_another_implementation_is_unknown()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        fixture.CreateQueue("other");
        var entity = (MessageEntity)fixture.GetEntity();
        BrokerFixture.Require(BrokerFixture.Send(entity));
        var message = TestMessages.CreateText();
        var transaction = new FakeTransactionManager().Begin(new object()).Value!;
        BrokerErrorCode[] codes =
        [
            entity.Enqueue(message, default, transaction).Error.Code,
            entity.EnqueueBatch([new(message, default)], new long[1], transaction).Code,
            entity.EnqueueTransfer("other", message, default, transaction).Error.Code,
            entity.CancelScheduled([1], transaction).Code,
            entity.Settle(Guid.NewGuid(), new Settlement(SettlementKind.Complete), transaction).Code,
        ];

        await Assert.That(codes.Distinct()).IsEquivalentTo([BrokerErrorCode.TransactionUnknown]);
        await Assert.That(BrokerFixture.Peek(entity)).IsEquivalentTo([1L]);
    }

    [Test]
    [Arguments(EntityKind.Topic)]
    [Arguments(EntityKind.DeadLetterQueue)]
    [Arguments(EntityKind.TransferDeadLetterQueue)]
    public async Task Only_a_queue_or_subscription_can_be_created(EntityKind kind)
    {
        var fixture = new EntityFixture();
        var settings = new EntitySettings(fixture.Entity.Description);
        var clocks = new BrokerClocks(TimeProvider.System, TimeProvider.System);

        await Assert.That(() => new MessageEntity(
                1, "name", kind, settings, clocks, fixture.Rewriter, EntityFixture.CreateForwarding(clocks), createdTicks: 0, TestSize.Create()))
            .Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>Sends messages and removes all but the given ones, which end up available.</summary>
    private static void LeaveOnly(EntityFixture fixture, int count, params long[] remaining)
    {
        fixture.SendMany(count);
        foreach (var delivery in fixture.Lock(count))
        {
            fixture.Settle(delivery, remaining.Contains(delivery.SequenceNumber) ? SettlementKind.Release : SettlementKind.Complete);
        }
    }
}
