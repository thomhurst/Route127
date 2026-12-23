namespace Route127.Azure.Broker.Tests;

/// <summary>
/// Messages that expire in entities that forward. No source covers this, so the results are those of docs/compatibility.md.
/// <see cref="MessageExpiryTests"/> has the rules for other entities.
/// </summary>
public class ForwardingExpiryTests
{
    private static readonly TimeSpan Minute = TimeSpan.FromMinutes(1);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Time_to_live_starts_again_at_the_destination(bool isTopic)
    {
        var fixture = new ForwardingFixture();
        var target = isTopic ? fixture.Subscribe("target", "sub") : fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        fixture.Send("source", timeToLive: Minute);

        fixture.Broker.Clock.Advance(Minute / 2);
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target).Single().ExpiresAt).IsEqualTo(fixture.Broker.Clock.GetUtcNow() + Minute);

        fixture.Broker.Clock.Advance(Minute);
        var (sink, _) = BrokerFixture.Receive(target, credit: 1);
        await Assert.That(sink.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Time_to_live_of_a_scheduled_message_goes_with_it()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue("source", "target");
        fixture.Send("source", scheduled: fixture.Broker.Clock.GetUtcNow() + (5 * Minute), timeToLive: Minute);

        fixture.Broker.Clock.Advance(5 * Minute);
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target).Single().ExpiresAt).IsEqualTo(fixture.Broker.Clock.GetUtcNow() + Minute);
    }

    [Test]
    public async Task Default_time_to_live_of_the_source_stays_there()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue(new QueueDescription("source") { ForwardTo = "target", DefaultMessageTimeToLive = Minute });
        fixture.Send("source");
        fixture.Send("source", timeToLive: TimeSpan.MaxValue);

        fixture.Forward();
        var (sink, _) = BrokerFixture.Receive(target, credit: 2);

        await Assert.That(sink.Deliveries.Select(delivery => delivery.ExpiresAt)).IsEquivalentTo(new DateTimeOffset?[] { null, null });
    }

    // One more than a claim handles before it releases the lock, a few times, and then a message that is still valid.
    [Test]
    [Arguments(1, false)]
    [Arguments(1, true)]
    [Arguments((3 * MessageExpiry.GroupSize) + 1, false)]
    [Arguments((3 * MessageExpiry.GroupSize) + 1, true)]
    public async Task Expired_messages_are_dropped_or_dead_lettered_and_not_forwarded(int count, bool isDeadLettered)
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var source = fixture.CreateQueue(
            new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = isDeadLettered });
        for (var i = 0; i < count; i++)
        {
            fixture.Send("source", "expired", timeToLive: Minute);
        }

        fixture.Send("source", "valid");
        fixture.Broker.Clock.Advance(Minute);
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["valid"]);
        await Assert.That(ForwardingFixture.Peek(source)).IsEmpty();
        var info = fixture.GetInfo("source");
        await Assert.That(info.DeadLetterMessageCount).IsEqualTo(isDeadLettered ? count : 0);
        await Assert.That(info.TransferDeadLetterMessageCount).IsEqualTo(0);
        await Assert.That(info.TransferMessageCount).IsEqualTo(0);
        await Assert.That(fixture.Broker.WaitingForwarders).IsEqualTo(0);
        await Assert.That(fixture.Broker.Timers.Created.Any(timer => timer.IsSet)).IsFalse();
        if (isDeadLettered)
        {
            await Assert.That(fixture.GetReason(ForwardingFixture.Peek(source.DeadLetterQueue!)[0]).Reason).IsEqualTo("TTLExpiredException");
        }
    }

    [Test]
    public async Task Expired_message_of_a_source_with_sessions_is_not_forwarded()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        fixture.CreateQueue(new QueueDescription("source")
        {
            ForwardTo = "target", RequiresSession = true, DeadLetteringOnMessageExpiration = true,
        });
        fixture.Send("source", "expired", sessionId: "a", timeToLive: Minute);
        fixture.Send("source", "valid", sessionId: "a");

        fixture.Broker.Clock.Advance(Minute);
        fixture.Forward();

        await Assert.That(ForwardingFixture.PeekBodies(target)).IsEquivalentTo(["valid"]);
        await Assert.That(fixture.GetInfo("source").DeadLetterMessageCount).IsEqualTo(1);
    }

    // The table of the issue: a message in the dead-letter subqueue moves whatever put it there, and expiry is one of the reasons.
    [Test]
    public async Task Message_that_was_dead_lettered_because_it_expired_is_forwarded_from_the_subqueue()
    {
        var fixture = new ForwardingFixture();
        var target = fixture.CreateQueue("target");
        var deadLetters = fixture.CreateQueue("dead-letters");
        fixture.CreateQueue(new QueueDescription("source")
        {
            ForwardTo = "target", ForwardDeadLetteredMessagesTo = "dead-letters", DeadLetteringOnMessageExpiration = true,
        });
        fixture.Send("source", timeToLive: Minute);

        fixture.Broker.Clock.Advance(Minute);
        fixture.Forward();

        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        var forwarded = ForwardingFixture.Peek(deadLetters).Single();
        await Assert.That(forwarded.DeadLetterSource).IsEqualTo("source");
        await Assert.That(fixture.GetReason(forwarded).Reason).IsEqualTo("TTLExpiredException");
        await Assert.That(forwarded.ExpiresAt).IsEqualTo(fixture.Broker.Clock.GetUtcNow() + Minute);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_that_expires_during_an_attempt_that_fails_is_not_tried_again(bool isDeadLettered)
    {
        // The id needs more memory than there is.
        var fixture = new ForwardingFixture(memoryBudgetInBytes: 4_000);
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        fixture.CreateQueue(new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = isDeadLettered });
        fixture.Send("source", messageId: new string('x', 4_000), timeToLive: Minute);

        // The first read is that of the claim, and the second one that of the send to the destination.
        fixture.Broker.Timers.OnNextRead = () =>
            fixture.Broker.Timers.OnNextRead = () => fixture.Broker.Clock.Advance(Minute);
        fixture.Forward();

        var info = fixture.GetInfo("source");
        await Assert.That((info.TransferMessageCount, info.DeadLetterMessageCount)).IsEqualTo((0, isDeadLettered ? 1 : 0));

        fixture.Broker.ConnectionClock.Advance(TimeSpan.FromSeconds(1));
        fixture.Forward();
        await Assert.That(ForwardingFixture.Peek(target)).IsEmpty();
        await Assert.That(fixture.Broker.ConnectionTimers.Created.Any(timer => timer.IsSet)).IsFalse();
    }
}
