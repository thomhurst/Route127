using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class ScheduledMessageTests
{
    private static readonly TimeSpan Tick = TimeSpan.FromTicks(1);

    [Test]
    public async Task Message_becomes_active_exactly_at_its_time_with_a_new_number_and_enqueued_time()
    {
        var fixture = new EntityFixture();
        var sentAt = fixture.Clock.GetUtcNow();
        var time = sentAt.AddHours(1);
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 10);
        var message = TestMessages.CreateText();
        var number = Schedule(fixture, time, message);
        fixture.Send();

        fixture.Clock.Advance(TimeSpan.FromHours(1) - TimeSpan.FromMilliseconds(1));

        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        var waiting = fixture.Peek().Single();
        await Assert.That((waiting.SequenceNumber, waiting.State, waiting.EnqueuedTime)).IsEqualTo((number, MessageState.Scheduled, sentAt));

        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        var delivery = sink.Deliveries[^1];
        await Assert.That(delivery.Message).IsSameReferenceAs(message);
        await Assert.That((delivery.SequenceNumber, delivery.EnqueuedSequenceNumber)).IsEqualTo((3L, 3L));
        await Assert.That((delivery.State, delivery.EnqueuedTime)).IsEqualTo((MessageState.Active, time));
        await Assert.That(fixture.Peek()).IsEmpty();
    }

    // The timer of a busy host rings late, and clients compare the two times in whole seconds.
    [Test]
    public async Task Enqueued_time_is_the_scheduled_time_when_the_timer_is_late_and_is_never_earlier()
    {
        var fixture = new EntityFixture();
        var whole = fixture.Clock.GetUtcNow().AddSeconds(10);
        Schedule(fixture, whole);
        Schedule(fixture, whole + Tick);

        fixture.Clock.Advance(TimeSpan.FromMinutes(5));

        await Assert.That(fixture.Peek().Select(delivery => delivery.EnqueuedTime))
            .IsEquivalentTo([whole, whole.AddMilliseconds(1)], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Messages_become_active_in_the_order_of_their_times_and_then_of_their_numbers()
    {
        var fixture = new EntityFixture();
        var now = fixture.Clock.GetUtcNow();
        EncodedMessage[] messages = [.. Enumerable.Range(0, 5).Select(index => TestMessages.CreateText($"{index}"))];
        int[] seconds = [3, 1, 3, 2, 1];
        for (var i = 0; i < messages.Length; i++)
        {
            Schedule(fixture, now.AddSeconds(seconds[i]), messages[i]);
        }

        fixture.Clock.Advance(TimeSpan.FromSeconds(3));

        await Assert.That(fixture.Peek().Select(delivery => Array.IndexOf(messages, delivery.Message)))
            .IsEquivalentTo([1, 4, 3, 0, 2], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Batch_can_mix_scheduled_and_other_messages()
    {
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        var scheduled = new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddMinutes(1) };
        var numbers = new long[3];
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 10);

        BrokerFixture.Require(fixture.Entity.EnqueueBatch([new(message, scheduled), new(message, default), new(message, scheduled)], numbers));

        await Assert.That(numbers).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(sink.Numbers()).IsEquivalentTo([2L, 4L, 5L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Many_due_messages_all_become_active_in_one_ring()
    {
        const int Count = 1000;
        var fixture = new EntityFixture();
        var time = fixture.Clock.GetUtcNow().AddMinutes(1);
        for (var i = 0; i < Count; i++)
        {
            Schedule(fixture, time);
        }

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        var info = fixture.Entity.GetRuntimeInfo()!.Value;
        await Assert.That((info.ActiveMessageCount, info.ScheduledMessageCount)).IsEqualTo(((long)Count, 0L));
        await Assert.That(fixture.Peek(max: 1).Single().SequenceNumber).IsEqualTo(Count + 1);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
    }

    [Test]
    public async Task Counts_and_size_include_scheduled_messages()
    {
        var fixture = new EntityFixture();
        fixture.Send("123");
        var number = Schedule(fixture, fixture.Clock.GetUtcNow().AddHours(1), TestMessages.CreateText("45678"));

        var before = fixture.Entity.GetRuntimeInfo()!.Value;
        BrokerFixture.Require(fixture.Entity.CancelScheduled([number]));
        var after = fixture.Entity.GetRuntimeInfo()!.Value;

        await Assert.That((before.ActiveMessageCount, before.ScheduledMessageCount, before.SizeInBytes)).IsEqualTo((1L, 1L, 8L));
        await Assert.That((after.ActiveMessageCount, after.ScheduledMessageCount, after.DeadLetterMessageCount, after.SizeInBytes))
            .IsEqualTo((1L, 0L, 0L, 3L));
    }

    [Test]
    public async Task Cancelled_message_never_becomes_active()
    {
        var fixture = new EntityFixture();
        var time = fixture.Clock.GetUtcNow().AddMinutes(1);
        long[] numbers = [Schedule(fixture, time), Schedule(fixture, time), Schedule(fixture, time)];

        // A number that occurs twice counts once.
        BrokerFixture.Require(fixture.Entity.CancelScheduled([numbers[2], numbers[0], numbers[2]]));
        fixture.Clock.Advance(TimeSpan.FromHours(1));

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([4L]);
    }

    // Unconfirmed: the error, and that one bad number cancels nothing. See docs/compatibility.md.
    [Test]
    public async Task Cancel_with_a_number_that_is_not_scheduled_cancels_nothing()
    {
        var fixture = new EntityFixture();
        var active = fixture.Send();
        var activated = Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        var cancelled = Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));
        BrokerFixture.Require(fixture.Entity.CancelScheduled([cancelled]));
        var waiting = Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));

        foreach (var number in new[] { active, activated, cancelled, waiting + 1, 0, -1, long.MaxValue })
        {
            await Assert.That(fixture.Entity.CancelScheduled([waiting, number]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        }

        await Assert.That(fixture.Entity.GetRuntimeInfo()!.Value.ScheduledMessageCount).IsEqualTo(1);
        BrokerFixture.Require(fixture.Entity.CancelScheduled([waiting]));
    }

    [Test]
    public async Task Scheduled_and_deferred_messages_are_not_mistaken_for_each_other()
    {
        var fixture = new EntityFixture();
        var entity = fixture.Entity;
        var scheduled = Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));
        var destination = new OutgoingDelivery[1];

        await Assert.That(entity.ReceiveBySequenceNumber([scheduled], ReceiveMode.PeekLock, null, destination).Error.Code)
            .IsEqualTo(BrokerErrorCode.MessageNotFound);

        // The refused request left the message scheduled, and once active it can be deferred like any other.
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        var active = fixture.Lock(max: 1).Single();
        await Assert.That(fixture.Settle(active, SettlementKind.Defer)).IsEqualTo(BrokerErrorCode.None);

        await Assert.That(entity.CancelScheduled([active.SequenceNumber]).Code).IsEqualTo(BrokerErrorCode.MessageNotFound);
        BrokerFixture.Require(entity.ReceiveBySequenceNumber([active.SequenceNumber], ReceiveMode.PeekLock, null, destination).Error);
        await Assert.That((destination[0].SequenceNumber, destination[0].State)).IsEqualTo((active.SequenceNumber, MessageState.Deferred));
    }

    [Test]
    public async Task Cancel_needs_a_number_and_an_entity_that_accepts_messages()
    {
        var fixture = new EntityFixture();
        var number = Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));

        await Assert.That(fixture.Entity.CancelScheduled([]).Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(fixture.DeadLetterQueue.CancelScheduled([number]).Code).IsEqualTo(BrokerErrorCode.NotAllowed);
        fixture.Update(queue => queue with { Status = "SendDisabled" });
        await Assert.That(fixture.Entity.CancelScheduled([number]).Code).IsEqualTo(BrokerErrorCode.EntityDisabled);
    }

    // The message was accepted before the change.
    [Test]
    public async Task Message_becomes_active_while_the_queue_does_not_accept_messages()
    {
        var fixture = new EntityFixture();
        Schedule(fixture, fixture.Clock.GetUtcNow().AddMinutes(1));
        fixture.Update(queue => queue with { Status = "SendDisabled" });

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(fixture.Peek().Single().State).IsEqualTo(MessageState.Active);
    }

    [Test]
    public async Task Exactly_one_of_a_cancel_and_the_activation_wins()
    {
        var clock = new SilentClock();
        var wins = 0;
        for (var round = 0; round < 500; round++)
        {
            var ring = new ManualTimer(clock);
            var entity = EntityFixture.CreateQueue(ring, BrokerFixture.CreateRewriter());
            var sink = new RecordingDeliverySink();
            BrokerFixture.Require(entity.AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete))).UpdateCredit(1, drain: false);
            var sent = entity.Enqueue(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = clock.Now.AddMinutes(1) });
            clock.Now = clock.Now.AddMinutes(1);
            using var start = new Barrier(2);

            var cancel = Task.Run(() =>
            {
                start.SignalAndWait();
                return entity.CancelScheduled([sent.SequenceNumber]);
            });
            start.SignalAndWait();
            ring.Ring();
            var error = await cancel;

            wins += error.IsSuccess ? 1 : 0;
            await Assert.That(sink.Deliveries.Count).IsEqualTo(error.IsSuccess ? 0 : 1);
            await Assert.That(error.Code).IsEqualTo(error.IsSuccess ? BrokerErrorCode.None : BrokerErrorCode.MessageNotFound);
        }

        TestContext.Current!.Output.WriteLine($"The cancel won {wins} of 500 rounds.");
    }

    // A timer accepts at most about 49.7 days.
    [Test]
    public async Task Message_can_be_scheduled_for_a_distant_date()
    {
        var fixture = new EntityFixture();
        var last = Schedule(fixture, DateTimeOffset.MaxValue);
        Schedule(fixture, fixture.Clock.GetUtcNow().AddDays(60));

        fixture.Clock.Advance(TimeSpan.FromDays(60) - TimeSpan.FromMilliseconds(1));
        await Assert.That(fixture.Peek().All(delivery => delivery.State == MessageState.Scheduled)).IsTrue();
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));

        await Assert.That(fixture.Peek().Select(delivery => (delivery.SequenceNumber, delivery.State)))
            .IsEquivalentTo([(last, MessageState.Scheduled), (3L, MessageState.Active)], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Timer_exists_and_is_set_only_while_something_is_scheduled()
    {
        var fixture = new EntityFixture();
        var now = fixture.Clock.GetUtcNow();
        fixture.Send();
        await Assert.That(fixture.Timers.Created).IsEmpty();

        var late = Schedule(fixture, now.AddHours(2));
        var early = Schedule(fixture, now.AddHours(1));
        var timer = fixture.Timers.Created.Single();
        await Assert.That(timer.Wait).IsEqualTo(TimeSpan.FromHours(1));

        BrokerFixture.Require(fixture.Entity.CancelScheduled([early]));
        await Assert.That(timer.Wait).IsEqualTo(TimeSpan.FromHours(2));

        BrokerFixture.Require(fixture.Entity.CancelScheduled([late]));
        await Assert.That(timer.IsSet).IsFalse();

        Schedule(fixture, now.AddHours(1));
        await Assert.That(timer.IsSet).IsTrue();
        fixture.Clock.Advance(TimeSpan.FromHours(1));
        await Assert.That(timer.IsSet).IsFalse();
        await Assert.That(timer.Rings).IsEqualTo(1);
    }

    [Test]
    public async Task Deleting_the_queue_turns_the_timer_off_and_forgets_the_messages()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var entity = (MessageEntity)fixture.GetEntity();
        entity.Enqueue(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = fixture.Clock.GetUtcNow().AddHours(1) });

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue"));

        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
        await Assert.That(entity.ScheduleCounts.Entries).IsEqualTo(0);
        await Assert.That(entity.CancelScheduled([1]).Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
    }

    [Test]
    public async Task Cancelled_messages_leave_no_memory_behind()
    {
        const int Count = 100_000;
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        var kept = Schedule(fixture, fixture.Clock.GetUtcNow().AddDays(2), message);
        BrokerFixture.Require(fixture.Entity.CancelScheduled([Schedule(fixture, fixture.Clock.GetUtcNow().AddDays(1), message)]));
        var segments = fixture.Entity.SegmentCount;
        var numbers = new long[Count];
        for (var i = 0; i < Count; i++)
        {
            numbers[i] = Schedule(fixture, fixture.Clock.GetUtcNow().AddSeconds(1 + (i % 1000)), message);
        }

        await Assert.That(fixture.Entity.ScheduleCounts.Entries).IsGreaterThanOrEqualTo(Count);
        foreach (var chunk in numbers.Chunk(100))
        {
            BrokerFixture.Require(fixture.Entity.CancelScheduled(chunk));
        }

        // The spare segment is one more, because the one with the first message stays.
        await Assert.That(fixture.Entity.SegmentCount).IsLessThanOrEqualTo(segments + 1);
        await Assert.That(fixture.Entity.ScheduleCounts.Entries).IsLessThanOrEqualTo(ExpiryTracker.MinimumEntries);
        await Assert.That(fixture.Entity.ScheduleCounts.Capacity).IsLessThanOrEqualTo(2048);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([kept]);
    }

    // It can be cancelled until its time, like any other.
    [Test]
    public async Task Message_with_a_large_header_is_dead_lettered_at_its_time()
    {
        var fixture = new EntityFixture();
        var time = fixture.Clock.GetUtcNow().AddMinutes(1);
        var large = TestMessages.Create(new byte[DeadLettering.MaxHeaderSize + 1], [], [], [], [1]);
        Schedule(fixture, time, large);
        BrokerFixture.Require(fixture.Entity.EnqueueBatch(
            [new(large, new SendOptions { ScheduledEnqueueTime = time }), new(TestMessages.CreateText(), default)], new long[2]));
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        BrokerFixture.Require(fixture.Entity.CancelScheduled([1]));

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([3L]);
        var dead = fixture.Lock(max: 5, fixture.DeadLetterQueue).Single();
        await Assert.That((dead.EnqueuedSequenceNumber, dead.EnqueuedTime)).IsEqualTo((4L, time));
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("HeaderSizeExceeded"));
    }

    [Test]
    public async Task Session_message_reaches_its_receiver_at_its_time()
    {
        var fixture = new SessionFixture();
        var time = fixture.Clock.GetUtcNow().AddSeconds(30);
        var (sink, _) = fixture.Receive(fixture.Accept("a"), credit: 10);
        ScheduleInSession(fixture, "a", time);
        ScheduleInSession(fixture, "b", time);
        await Assert.That(fixture.Peek("a").Single().State).IsEqualTo(MessageState.Scheduled);

        fixture.Clock.Advance(TimeSpan.FromSeconds(30));

        var delivery = sink.Deliveries.Single();
        await Assert.That((delivery.SequenceNumber, delivery.EnqueuedTime)).IsEqualTo((3L, time));
        await Assert.That(fixture.Settle(delivery, sessionId: "a")).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(fixture.Peek("b").Numbers()).IsEquivalentTo([4L]);
    }

    [Test]
    public async Task Session_becomes_available_when_its_message_becomes_active()
    {
        var fixture = new SessionFixture();
        ScheduleInSession(fixture, "a", fixture.Clock.GetUtcNow().AddMinutes(1));
        await Assert.That(fixture.TryAccept(null).IsSuccess).IsFalse();
        await Assert.That(fixture.List()).IsEmpty();
        var waiting = fixture.StartAccept();

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(BrokerFixture.Require(await waiting).SessionId).IsEqualTo("a");
        await Assert.That(fixture.List()).IsEquivalentTo(["a"]);
    }

    [Test]
    public async Task Cancelled_or_dead_lettered_session_messages_leave_no_session()
    {
        var fixture = new SessionFixture();
        var time = fixture.Clock.GetUtcNow().AddMinutes(1);
        BrokerFixture.Require(fixture.Entity.CancelScheduled([ScheduleInSession(fixture, "a", time)]));
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
        ScheduleInSession(fixture, "b", time, TestMessages.Create(new byte[DeadLettering.MaxHeaderSize + 1], [], [], [], [1]));

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.DeadLetterQueue.PeekOne().EnqueuedSequenceNumber).IsEqualTo(3);
    }

    // Until https://github.com/thomhurst/Route127/issues/172. The scheduled time must not be ignored.
    [Test]
    public async Task Topic_refuses_a_scheduled_message()
    {
        var fixture = new TopicFixture();
        var subscription = fixture.Subscribe("sub");
        var now = fixture.Broker.Clock.GetUtcNow();
        var later = new EnqueueItem(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = now.AddHours(1) });
        var past = new EnqueueItem(TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = now });

        await Assert.That(fixture.Topic.Enqueue(later.Message, later.Options).Error.Code).IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(fixture.Topic.EnqueueBatch([past, later], new long[2]).Code).IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(fixture.Topic.CancelScheduled([1]).Code).IsEqualTo(BrokerErrorCode.NotSupported);
        await Assert.That(TopicFixture.Peek(subscription)).IsEmpty();

        // A time that has passed schedules nothing.
        await Assert.That(fixture.Topic.Enqueue(past.Message, past.Options).Error.IsSuccess).IsTrue();
        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(1);
    }

    private static long Schedule(EntityFixture fixture, DateTimeOffset time, EncodedMessage? message = null)
    {
        var result = fixture.Entity.Enqueue(message ?? TestMessages.CreateText(), new SendOptions { ScheduledEnqueueTime = time });
        BrokerFixture.Require(result.Error);
        return result.SequenceNumber;
    }

    private static long ScheduleInSession(SessionFixture fixture, string sessionId, DateTimeOffset time, EncodedMessage? message = null)
    {
        var result = fixture.Entity.Enqueue(
            message ?? TestMessages.CreateText(), new SendOptions { SessionId = sessionId, ScheduledEnqueueTime = time });
        BrokerFixture.Require(result.Error);
        return result.SequenceNumber;
    }

    /// <summary>A clock whose last timer rings when the test says so.</summary>
    private sealed class ManualTimer(TimeProvider clock) : TimeProvider
    {
        public Action Ring { get; private set; } = () => { };

        public override DateTimeOffset GetUtcNow() => clock.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            Ring = () => callback(state);
            return clock.CreateTimer(callback, state, dueTime, period);
        }
    }
}
