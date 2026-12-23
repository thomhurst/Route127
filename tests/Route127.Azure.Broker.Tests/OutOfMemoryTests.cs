using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// What timers and work items of the thread pool do when an allocation fails. An exception from one would end the process. The fakes
/// throw it, so no test needs a machine without memory.
/// </summary>
public class OutOfMemoryTests
{
    private static readonly TimeSpan Retry = LockTimer.RetryDelay;

    [Test]
    public async Task Timer_whose_callback_fails_rings_again()
    {
        var fixture = new EntityFixture();
        var logger = new RecordingLogger();
        var rings = 0;
        var timer = new LockTimer(
            fixture.Timers,
            () =>
            {
                if (++rings < 3)
                {
                    throw new OutOfMemoryException();
                }
            },
            new TimerRetries(fixture.Clock, logger));
        timer.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
        timer.Apply();

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        await Assert.That(rings).IsEqualTo(1);
        fixture.Clock.Advance(Retry - TimeSpan.FromMilliseconds(1));
        await Assert.That(rings).IsEqualTo(1);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(rings).IsEqualTo(2);
        fixture.Clock.Advance(Retry);
        await Assert.That(rings).IsEqualTo(3);

        fixture.Clock.Advance(TimeSpan.FromDays(1));
        await Assert.That(rings).IsEqualTo(3);
        await Assert.That(logger.GetTexts(LogLevel.Error).Length).IsEqualTo(2);
    }

    // Only a lack of memory passes. Anything else is a defect, and has to be seen.
    [Test]
    public async Task Timer_whose_callback_has_a_defect_does_not_hide_it()
    {
        var fixture = new EntityFixture();
        Exception? seen = null;
        fixture.Timers.OnException = exception => seen = exception;
        var timer = new LockTimer(fixture.Timers, () => throw new InvalidOperationException());
        timer.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
        timer.Apply();

        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(seen).IsTypeOf<InvalidOperationException>();
    }

    [Test]
    public async Task Timer_that_cannot_be_created_is_created_by_the_next_call()
    {
        var fixture = new EntityFixture();
        var rings = 0;
        var timer = new LockTimer(fixture.Timers, () => rings++);
        fixture.Timers.OnCreate = () => throw new OutOfMemoryException();
        timer.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);

        timer.Apply();
        fixture.Timers.OnCreate = () => { };
        timer.Apply();
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(rings).IsEqualTo(1);
    }

    [Test]
    public async Task Timers_that_cannot_be_created_are_created_without_another_call()
    {
        var fixture = new EntityFixture();
        var connectionClock = new FakeTimeProvider();
        var logger = new RecordingLogger();
        var retries = new TimerRetries(connectionClock, logger);
        var rings = new int[3];
        var timers = Enumerable.Range(0, rings.Length).Select(i => new LockTimer(fixture.Timers, () => rings[i]++, retries)).ToArray();
        fixture.Timers.OnCreate = () => throw new OutOfMemoryException();
        foreach (var timer in timers)
        {
            timer.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
            timer.Apply();
            timer.Apply();
        }

        // Still no memory at the first retry.
        connectionClock.Advance(Retry);
        await Assert.That(logger.GetTexts(LogLevel.Error).Length).IsEqualTo(9);

        fixture.Timers.OnCreate = () => { };
        connectionClock.Advance(Retry);
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(rings).IsEquivalentTo([1, 1, 1]);
        connectionClock.Advance(TimeSpan.FromDays(1));
        await Assert.That(logger.GetTexts(LogLevel.Error).Length).IsEqualTo(9);
    }

    [Test]
    public async Task Timer_that_cannot_be_created_does_not_delay_the_retry_of_others()
    {
        var fixture = new EntityFixture();
        var connectionClock = new FakeTimeProvider();
        var retries = new TimerRetries(connectionClock, new RecordingLogger());
        var rings = 0;
        var first = new LockTimer(fixture.Timers, () => rings++, retries);
        var second = new LockTimer(fixture.Timers, () => { }, retries);
        fixture.Timers.OnCreate = () => throw new OutOfMemoryException();
        first.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
        first.Apply();
        connectionClock.Advance(Retry / 2);
        second.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
        second.Apply();
        fixture.Timers.OnCreate = () => { };

        connectionClock.Advance(Retry / 2);
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));

        await Assert.That(rings).IsEqualTo(1);
    }

    [Test]
    public async Task Lock_whose_timer_cannot_be_created_ends_without_another_call()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var entity = (MessageEntity)fixture.GetEntity();
        BrokerFixture.Require(BrokerFixture.Send(entity));
        fixture.Timers.OnCreate = () => throw new OutOfMemoryException();
        BrokerFixture.Receive(entity, credit: 1, ReceiveMode.PeekLock).Consumer.Close();
        fixture.Timers.OnCreate = () => { };
        await Assert.That(entity.LockCounts.Locks).IsEqualTo(1);

        fixture.ConnectionClock.Advance(Retry);
        fixture.Clock.Advance(TimeSpan.FromMinutes(5));

        await Assert.That(entity.LockCounts.Locks).IsEqualTo(0);
    }

    // What the callback did not finish is still to do, whatever another thread requests before the retry.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Retry_of_a_callback_survives_a_later_request(bool isDuringCallback)
    {
        var fixture = new EntityFixture();
        var rings = 0;
        LockTimer? timer = null;
        timer = new LockTimer(fixture.Timers, () =>
        {
            if (++rings == 1)
            {
                if (isDuringCallback)
                {
                    RequestNever();
                }

                throw new OutOfMemoryException();
            }
        });
        timer.Request(fixture.Clock.GetUtcNow().UtcTicks + TimeSpan.TicksPerMinute);
        timer.Apply();
        fixture.Clock.Advance(TimeSpan.FromMinutes(1));
        fixture.Clock.Advance(Retry / 2);
        if (!isDuringCallback)
        {
            RequestNever();
        }

        fixture.Clock.Advance(Retry / 2);
        await Assert.That(rings).IsEqualTo(2);

        // The second call did it, so nothing is left.
        RequestNever();
        fixture.Clock.Advance(TimeSpan.FromDays(1));
        await Assert.That(rings).IsEqualTo(2);

        void RequestNever()
        {
            timer!.Request(LockTimer.Never);
            timer.Apply();
        }
    }

    [Test]
    public async Task Locks_end_later_when_there_was_no_memory_at_their_time()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        fixture.Lock();
        fixture.Timers.OnNextRead = () => throw new OutOfMemoryException();

        fixture.Clock.Advance(EntityFixture.LockDuration);
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(1);

        fixture.Clock.Advance(Retry);
        await Assert.That(fixture.Entity.LockCounts.Locks).IsEqualTo(0);
        await Assert.That(fixture.Lock().Single().DeliveryCount).IsEqualTo(1);
    }

    [Test]
    public async Task Wait_for_a_session_ends_later_when_there_was_no_memory_at_its_time()
    {
        var fixture = new SessionFixture();
        var wait = fixture.StartAccept();
        fixture.Timers.OnNextRead = () => throw new OutOfMemoryException();

        fixture.ConnectionClock.Advance(SessionFixture.Wait);
        await Assert.That(wait.IsCompleted).IsFalse();

        fixture.ConnectionClock.Advance(Retry);
        await Assert.That((await wait).Error.Code).IsEqualTo(BrokerErrorCode.Timeout);
    }

    [Test]
    public async Task Forwarder_that_cannot_be_queued_is_queued_by_its_timer()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source", "target");
        fixture.Broker.Queueing = () => throw new OutOfMemoryException();

        fixture.Send("source", "1");
        fixture.Broker.ConnectionClock.Advance(Retry);
        await Assert.That(fixture.Forward()).IsEqualTo(0);
        await Assert.That(ForwardingFixture.PeekBodies(source)).IsEquivalentTo(["1"]);

        fixture.Broker.Queueing = null;
        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Send("source", "2");
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
    }

    // Nothing else happens on the entities, so only the timer can end the wait.
    [Test]
    [Arguments("queue")]
    [Arguments("subscription")]
    public async Task Dead_letters_that_cannot_be_queued_are_forwarded_by_the_timer(string source)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        if (source == "queue")
        {
            fixture.CreateQueue("source", deadLettersTo: "target");
        }
        else
        {
            fixture.Subscribe("source", "sub", deadLettersTo: "target");
        }

        // Its header is too large, so it is dead-lettered without a receiver. The target does the same with it.
        var message = new EncodedMessage(
            new byte[DeadLettering.MaxHeaderSize + 1],
            new MessageSections { Properties = new SectionRange(0, DeadLettering.MaxHeaderSize + 1) });
        fixture.Broker.Queueing = () => throw new OutOfMemoryException();
        BrokerFixture.Require(fixture.Broker.GetEntity("source").Enqueue(message, default).Error);
        fixture.Broker.Queueing = null;
        await Assert.That(fixture.Forward()).IsEqualTo(0);

        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target.DeadLetterQueue!).Length).IsEqualTo(1);
    }

    // It leaves the thread pool after a number of messages, and has to come back.
    [Test]
    public async Task Forwarder_that_cannot_be_queued_again_after_a_group_goes_on_later()
    {
        const int Messages = 150;
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        for (var i = 0; i < Messages; i++)
        {
            fixture.Send("source");
        }

        fixture.Broker.Queueing = () => throw new OutOfMemoryException();
        fixture.Forward();
        await Assert.That(fixture.GetInfo("target").ActiveMessageCount).IsBetween(1, Messages - 1);

        fixture.Broker.Queueing = null;
        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();

        await Assert.That(fixture.GetInfo("target").ActiveMessageCount).IsEqualTo(Messages);
    }

    [Test]
    public async Task Message_goes_back_and_is_forwarded_later_when_its_run_has_no_memory()
    {
        var logger = new RecordingLogger();
        var fixture = new ForwardingFixture(logger: logger);
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source", "target");
        fixture.Send("source", "1");
        fixture.Send("source", "2");
        fixture.Broker.Properties.Creating = () => throw new OutOfMemoryException();

        fixture.Forward();
        await Assert.That(ForwardingFixture.PeekBodies(source)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("source"))).IsEmpty();
        await Assert.That(logger.GetTexts(LogLevel.Error).Length).IsEqualTo(1);

        fixture.Broker.Properties.Creating = null;
        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["1", "2"], CollectionOrdering.Matching);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
    }

    // The destination refused it, so nobody has a copy. The clock is read for the move to the subqueue.
    [Test]
    public async Task Refused_message_goes_back_and_is_dead_lettered_later_when_there_is_no_memory_for_that()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue(new QueueDescription("target") { MaxMessageSizeInKilobytes = 1 });
        var source = fixture.CreateQueue("source", "target");
        var body = new string('a', 2_000);
        fixture.Send("source", body);
        fixture.Broker.Properties.Creating = () => fixture.Broker.Timers.OnNextRead = () => throw new OutOfMemoryException();

        fixture.Forward();
        fixture.Broker.Properties.Creating = null;
        await Assert.That(ForwardingFixture.PeekBodies(source)).IsEquivalentTo([body]);
        await Assert.That(ForwardingFixture.Peek(fixture.GetFailed("source"))).IsEmpty();

        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        await Assert.That(ForwardingFixture.PeekBodies(fixture.GetFailed("source"))).IsEquivalentTo([body]);
    }

    [Test]
    public async Task Forwarder_that_cannot_claim_a_message_tries_again()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");

        // Only messages that expire need the clock for the claim.
        fixture.Send("source", timeToLive: TimeSpan.FromHours(1));
        fixture.Broker.Timers.OnNextRead = () => throw new OutOfMemoryException();

        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Length).IsEqualTo(1);
    }

    [Test]
    public async Task Forwarders_that_wait_for_memory_go_on_when_their_wake_cannot_be_queued()
    {
        const long Limit = 1_000_000;
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);

        // It needs memory for the id, which the source does not give back.
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        fixture.CreateQueue("source", "target");
        fixture.Send("source", messageId: "1");
        fixture.Broker.Memory.Add(2 * Limit);
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();

        fixture.Broker.Queueing = () => throw new OutOfMemoryException();
        fixture.Broker.Memory.Release(2 * Limit);
        fixture.Broker.Queueing = null;
        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);

        fixture.Broker.ConnectionClock.Advance(Retry);
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target).Length).IsEqualTo(1);
    }
}
