using Microsoft.Extensions.Logging.Abstractions;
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
        // The id needs more memory than the source gives back, and other data uses it all.
        const long Limit = 1_000_000;
        var fixture = new ForwardingFixture(memoryBudgetInBytes: Limit);
        var target = fixture.CreateQueue(new QueueDescription("target") { RequiresDuplicateDetection = true });
        fixture.CreateQueue(new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = isDeadLettered });
        fixture.Send("source", messageId: "1", timeToLive: Minute);
        fixture.Broker.Memory.Add(2 * Limit);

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

    // A send on another thread can add the first message that expires while the forwarder waits for the lock of the source.
    [Test]
    public async Task First_message_that_expires_is_not_forwarded_when_it_comes_just_before_the_claim()
    {
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("target");
        var source = fixture.CreateQueue(new QueueDescription("source") { ForwardTo = "target", DeadLetteringOnMessageExpiration = true });
        var forwarder = new InterruptedForwarder(fixture, source, () =>
        {
            fixture.Send("source", timeToLive: Minute);
            fixture.Broker.Clock.Advance(Minute);
        });

        forwarder.Execute();

        await Assert.That(forwarder.Claimed).IsEqualTo(0);
        await Assert.That(fixture.GetInfo("source").DeadLetterMessageCount).IsEqualTo(1);
    }

    /// <summary>Claims from an entity, and runs an action between its first look at the entity and the claim.</summary>
    private sealed class InterruptedForwarder(ForwardingFixture fixture, MessageEntity source, Action action)
        : Forwarder(CreateForwarding(fixture), source.SyncRoot, source.Path, source.ReasonLog)
    {
        private Action? _action = action;

        public int Claimed { get; private set; }

        protected override bool CanExpire
        {
            get
            {
                var canExpire = source.CanExpire;
                Interlocked.Exchange(ref _action, null)?.Invoke();

                return canExpire;
            }
        }

        protected override bool TryClaim(long now, out ClaimedMessage transfer)
        {
            var isClaimed = source.TryClaimTransfer(now, out transfer);
            Claimed += isClaimed ? 1 : 0;

            return isClaimed;
        }

        protected override void Remove(in ClaimedMessage transfer) => source.RemoveTransferred(transfer.Number);

        protected override bool Return(in ClaimedMessage transfer, long now) => source.ReturnTransfer(transfer.Number, now);

        protected override void UpdateSourceTimers() => source.UpdateTimers();

        protected override bool Fail(in ClaimedMessage transfer, EncodedMessage message, bool isUndeliverable) =>
            source.FailTransfer(transfer.Number, message, isUndeliverable, Forwarding.GetNow());

        // Without entities, because this forwarder must not deliver anything.
        private static Forwarding CreateForwarding(ForwardingFixture fixture) => new(
            new EntityRegistry(), fixture.Broker.Properties, BrokerFixture.CreateRewriter(),
            new BrokerClocks(fixture.Broker.Timers, fixture.Broker.ConnectionTimers), new MemoryBudget(long.MaxValue),
            NullLogger.Instance, _ => { });
    }
}
