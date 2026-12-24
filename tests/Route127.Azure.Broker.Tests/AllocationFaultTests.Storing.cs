using System.Text;
using Route127.Amqp.Server.Tests;
using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <content>Sending, activating and expiring. The memory that is counted shows whether something was left behind.</content>
public partial class AllocationFaultTests
{
    // Enough for the tables to grow in the middle of a batch.
    private const int BatchSize = 40;
    private static readonly TimeSpan Delay = TimeSpan.FromMinutes(5);

    [Test]
    [Arguments(false, false, false)]
    [Arguments(false, false, true)]
    [Arguments(false, true, false)]
    [Arguments(true, false, false)]
    [Arguments(true, true, false)]
    [Arguments(true, true, true)]
    public async Task Batch_that_cannot_be_stored_leaves_nothing_behind(bool requiresSession, bool isScheduled, bool hasTimeToLive)
    {
        var expected = 0L;
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = CreateQueue(fixture, requiresSession);
            var used = fixture.Broker.Memory.UsedInBytes;
            var items = CreateBatch(fixture, isScheduled, hasTimeToLive);
            var numbers = new long[items.Length];
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                BrokerFixture.Require(queue.EnqueueBatch(items, numbers));
                isSent = true;
            });
            if (!isSent)
            {
                await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
                await Assert.That(queue.GetStoredCount()).IsEqualTo(0);
                await Assert.That(queue.DeadLetterQueue!.GetStoredCount()).IsEqualTo(0);
                await Assert.That(requiresSession ? ((SessionManager)queue.Sessions!).Count : 0).IsEqualTo(0);

                // The ids are not known either, so this is no duplicate.
                BrokerFixture.Require(queue.EnqueueBatch(items, numbers));
            }

            await AssertStoredAsync(fixture, queue, isScheduled);
            expected = await AssertSameAsync(expected, fixture);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Message_that_cannot_be_stored_leaves_nothing_behind(bool requiresSession, bool isLarge)
    {
        var expected = 0L;
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = CreateQueue(fixture, requiresSession);
            var used = fixture.Broker.Memory.UsedInBytes;
            var message = isLarge ? LargeHeaderTests.Create(65_537) : TestMessages.CreateText();
            var options = new SendOptions { MessageId = "id", SessionId = Session, TimeToLive = Delay };
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                BrokerFixture.Require(queue.Enqueue(message, options).Error);
                isSent = true;
            });
            if (!isSent)
            {
                await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
                await Assert.That(queue.GetStoredCount()).IsEqualTo(0);
                BrokerFixture.Require(queue.Enqueue(message, options).Error);
            }

            fixture.Advance(Retry);
            await Assert.That(queue.GetStoredCount()).IsEqualTo(isLarge ? 0 : 1);
            await Assert.That(queue.DeadLetterQueue!.GetStoredCount()).IsEqualTo(isLarge ? 1 : 0);
            expected = await AssertSameAsync(expected, fixture);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Scheduled_messages_that_cannot_become_active_do_it_later(bool requiresSession)
    {
        var expected = 0L;
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = CreateQueue(fixture, requiresSession);
            var items = CreateBatch(fixture, isScheduled: true, hasTimeToLive: false);
            BrokerFixture.Require(queue.EnqueueBatch(items, new long[items.Length]));

            var hasFailed = AllocationFault.Run(number, () => fixture.Advance(Delay));
            await HealAsync(() => fixture.Advance(Retry));

            await AssertStoredAsync(fixture, queue, isScheduled: false);
            await Assert.That(TopicFixture.Peek(queue).Count(delivery => delivery.State != MessageState.Active)).IsEqualTo(0);
            expected = await AssertSameAsync(expected, fixture);

            return hasFailed;
        });
    }

    // Another subscription can have them although the send failed: https://github.com/thomhurst/Route127/issues/464.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Each_subscription_has_all_copies_or_none(bool requiresSession)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var subscriptions = Subscribe(fixture, requiresSession);
            var used = fixture.Broker.Memory.UsedInBytes;
            var topic = fixture.Broker.GetEntity("topic");
            var items = CreateBatch(fixture, isScheduled: false, hasTimeToLive: true, messageIds: false);
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                BrokerFixture.Require(topic.EnqueueBatch(items, new long[items.Length]));
                isSent = true;
            });
            foreach (var subscription in subscriptions)
            {
                var count = subscription.GetStoredCount() + subscription.DeadLetterQueue!.GetStoredCount();
                await Assert.That(count).IsEqualTo(items.Length).Or.IsEqualTo(isSent ? items.Length : 0);
            }

            // What nobody has does not count.
            await RemoveAllAsync(subscriptions);

            // The locks of the sessions end.
            fixture.Advance(TimeSpan.FromHours(1));
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

            return hasFailed;
        });
    }

    [Test]
    public async Task Topic_that_cannot_hold_scheduled_messages_holds_none()
    {
        var expected = 0L;
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            Subscribe(fixture, requiresSession: false);
            var used = fixture.Broker.Memory.UsedInBytes;
            var topic = fixture.Broker.GetEntity("topic");
            var items = CreateBatch(fixture, isScheduled: true, hasTimeToLive: true);
            var numbers = new long[items.Length];
            var isSent = false;

            var hasFailed = AllocationFault.Run(number, () =>
            {
                BrokerFixture.Require(topic.EnqueueBatch(items, numbers));
                isSent = true;
            });
            if (!isSent)
            {
                await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);
                await Assert.That(fixture.Entities.GetInfo("topic").ScheduledMessageCount).IsEqualTo(0);
                BrokerFixture.Require(topic.EnqueueBatch(items, numbers));
            }

            await Assert.That(fixture.Entities.GetInfo("topic").ScheduledMessageCount).IsEqualTo(items.Length);
            expected = await AssertSameAsync(expected, fixture);
            BrokerFixture.Require(topic.CancelScheduled(numbers));

            return hasFailed;
        });
    }

    // Those that were being given to the subscriptions can be lost, but what is counted stays right, and the next ones
    // follow. The loss is https://github.com/thomhurst/Route127/issues/464.
    [Test]
    public async Task Topic_goes_on_when_scheduled_messages_cannot_become_active()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var subscriptions = Subscribe(fixture, requiresSession: false);
            var used = fixture.Broker.Memory.UsedInBytes;
            var topic = fixture.Broker.GetEntity("topic");
            var items = CreateBatch(fixture, isScheduled: true, hasTimeToLive: false, messageIds: false);
            BrokerFixture.Require(topic.EnqueueBatch(items, new long[items.Length]));
            var later = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow() + (2 * Delay), MessageId = "later" };
            BrokerFixture.Require(topic.Enqueue(TestMessages.CreateText("later"), later).Error);

            var hasFailed = AllocationFault.Run(number, () => fixture.Advance(Delay));
            await HealAsync(() => fixture.Advance(Retry));
            await Assert.That(fixture.Entities.GetInfo("topic").ScheduledMessageCount).IsEqualTo(1);
            fixture.Advance(Delay);
            foreach (var subscription in subscriptions)
            {
                await Assert.That(TransactionFixture.Bodies(subscription)).Contains("later");
            }

            await RemoveAllAsync(subscriptions);
            fixture.Advance(TimeSpan.FromHours(1));
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

            return hasFailed;
        });
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Messages_whose_expiry_fails_expire_later(bool deadLetters)
    {
        await RepeatAsync(async number =>
        {
            var fixture = new TransactionFixture();
            var queue = fixture.CreateQueue(change: description => description with { DeadLetteringOnMessageExpiration = deadLetters });
            var used = fixture.Broker.Memory.UsedInBytes;

            // A listener, which lets the timer run.
            BrokerFixture.Receive(queue, credit: 0);
            var items = CreateBatch(fixture, isScheduled: false, hasTimeToLive: true, messageIds: false, hasLarge: false);
            BrokerFixture.Require(queue.EnqueueBatch(items, new long[items.Length]));

            var hasFailed = AllocationFault.Run(number, () => fixture.Advance(2 * Delay));

            // All but one that could not be dead-lettered, which expires again when a client looks for a message.
            fixture.Advance(Retry);
            await Assert.That(queue.GetStoredCount()).IsLessThanOrEqualTo(1);
            await HealAsync(() => fixture.Advance(Retry), () => TransactionFixture.Lock(queue));

            await Assert.That(queue.GetStoredCount()).IsEqualTo(0);
            await Assert.That(queue.DeadLetterQueue!.GetStoredCount()).IsEqualTo(deadLetters ? items.Length : 0);
            await RemoveAllAsync(queue);
            await Assert.That(fixture.Broker.Memory.UsedInBytes).IsEqualTo(used);

            return hasFailed;
        }, canHaveNone: !deadLetters);
    }

    // The caller holds the session, so nobody else could get it for as long as the caller did not know.
    [Test]
    public async Task Caller_whose_wait_ends_without_memory_is_told_later()
    {
        await RepeatAsync(async number =>
        {
            var fixture = new SessionFixture();
            var wait = fixture.StartAccept();

            var hasFailed = AllocationFault.Run(number, () => fixture.Send());
            if (fixture.Entity.GetStoredCount() == 0)
            {
                fixture.Send();
            }

            await HealAsync(() => fixture.Clock.Advance(Retry));

            // Either the caller has it, or it is free. The result of the caller arrives on another thread.
            var free = fixture.TryAccept();
            var held = free.IsSuccess ? free.Value : BrokerFixture.Require(await wait);
            await Assert.That(fixture.Receive(held, credit: 1).Sink.Deliveries.Count).IsEqualTo(1);

            return hasFailed;
        });
    }

    private static MessageEntity CreateQueue(TransactionFixture fixture, bool requiresSession) => fixture.CreateQueue(
        change: description => description with { RequiresSession = requiresSession, RequiresDuplicateDetection = true });

    private static MessageEntity[] Subscribe(TransactionFixture fixture, bool requiresSession, int maxDeliveryCount = 10)
    {
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { RequiresDuplicateDetection = true }));
        return [.. new[] { "a", "b", "c" }.Select(name =>
        {
            BrokerFixture.Require(fixture.Namespace.CreateSubscription(
                new SubscriptionDescription("topic", name) { RequiresSession = requiresSession, MaxDeliveryCount = maxDeliveryCount }, null));

            return fixture.Entities.Get($"topic/Subscriptions/{name}");
        })];
    }

    private static ChunkedMessage CreateChunked(string text) =>
        TestMessages.CreateChunked(Encoding.UTF8.GetBytes(text), ChunkedContent.Split(new byte[300], 100));

    /// <summary>Messages of a few sessions. Every tenth has a header that is too large, and every tenth a body in chunks.</summary>
    private static EnqueueItem[] CreateBatch(
        TransactionFixture fixture, bool isScheduled, bool hasTimeToLive, bool messageIds = true, bool hasLarge = true, int count = BatchSize)
    {
        var due = fixture.Broker.Clock.GetUtcNow() + Delay;

        return [.. Enumerable.Range(0, count).Select(i => new EnqueueItem(
            (i % 10) switch
            {
                3 => CreateChunked($"{i}"),
                5 when hasLarge => LargeHeaderTests.Create(65_537),
                _ => TestMessages.CreateText($"{i}"),
            },
            new SendOptions
            {
                MessageId = messageIds ? $"{i}" : null,
                SessionId = $"{i % 7}",
                ScheduledEnqueueTime = isScheduled ? due : null,

                // Not in order, so that some deadlines go to the heap.
                TimeToLive = hasTimeToLive ? Delay - TimeSpan.FromSeconds(i % 3) : null,
            }))];
    }

    /// <summary>Checks that an entity has the messages of <see cref="CreateBatch"/> in order.</summary>
    private static async Task AssertStoredAsync(TransactionFixture fixture, MessageEntity queue, bool isScheduled)
    {
        fixture.Advance(Retry);
        var large = isScheduled ? 0 : BatchSize / 10;
        await Assert.That(queue.DeadLetterQueue!.GetStoredCount()).IsEqualTo(large);
        await Assert.That(TransactionFixture.Bodies(queue).Where(body => body.Length <= 2).Select(int.Parse)).IsEquivalentTo(
            Enumerable.Range(0, BatchSize).Where(i => i % 10 != 5), CollectionOrdering.Matching);
        await Assert.That(queue.GetStoredCount()).IsEqualTo(BatchSize - large);
    }

    /// <summary>
    /// Checks that as much memory is counted as in the first repetition, which ends in the same way. Returns that value.
    /// </summary>
    private static async Task<long> AssertSameAsync(long expected, TransactionFixture fixture)
    {
        var used = fixture.Broker.Memory.UsedInBytes;
        await Assert.That(used).IsEqualTo(expected == 0 ? used : expected);

        return used;
    }

    /// <summary>Removes every message as clients do, so that only a leak is still counted.</summary>
    private static async Task RemoveAllAsync(params MessageEntity[] entities)
    {
        foreach (var entity in entities)
        {
            while (entity.Sessions is { } sessions && entity.GetStoredCount() > 0)
            {
                var held = BrokerFixture.Require(await sessions.AcceptAsync(null, TimeSpan.Zero, CancellationToken.None));
                var consumer = BrokerFixture.Require(
                    entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete, held)));
                consumer.UpdateCredit(1_000, drain: false);
                consumer.Close();
            }

            foreach (var other in new[] { entity, entity.DeadLetterQueue! })
            {
                if (other.Sessions is null)
                {
                    BrokerFixture.Receive(other, credit: 1_000).Consumer.Close();
                }

                await Assert.That(other.GetStoredCount()).IsEqualTo(0);
            }
        }
    }
}
