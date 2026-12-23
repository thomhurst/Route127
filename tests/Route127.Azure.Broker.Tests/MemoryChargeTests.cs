using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>Compares what the memory budget counts with the real growth of the heap.</summary>
/// <remarks>Alone, because other tests would change the heap at the same time.</remarks>
[NotInParallel]
public class MemoryChargeTests
{
    private const int Messages = 50_000;
    private const int BodySize = 1024;

    [Test]
    [Arguments(0)]
    [Arguments(Messages)]
    public async Task Queue_uses_what_is_counted(int locked)
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var queue = fixture.GetEntity();

        await AssertChargeAsync(fixture, () =>
        {
            for (var i = 0; i < Messages; i++)
            {
                BrokerFixture.Require(queue.Enqueue(Create(), default).Error);
            }

            if (locked > 0)
            {
                BrokerFixture.Require(queue.AddConsumer(new AcceptingSink(), new ConsumerOptions(ReceiveMode.PeekLock)))
                    .UpdateCredit((uint)locked, drain: false);
            }
        });
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task Scheduled_messages_use_what_is_counted(bool isTopic, bool hasSession)
    {
        var fixture = new BrokerFixture();
        _ = isTopic ? (object)fixture.CreateTopic() : fixture.CreateQueue();
        var entity = fixture.GetEntity(isTopic ? "topic" : "queue");
        var time = fixture.Clock.GetUtcNow().AddHours(1);

        await AssertChargeAsync(fixture, () =>
        {
            for (var i = 0; i < Messages; i++)
            {
                var options = new SendOptions { ScheduledEnqueueTime = time.AddSeconds(i), SessionId = hasSession ? $"session {i}" : null };
                BrokerFixture.Require(entity.Enqueue(Create(), options).Error);
            }
        });
    }

    [Test]
    public async Task Messages_that_expire_use_what_is_counted()
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue();
        var queue = fixture.GetEntity();

        await AssertChargeAsync(fixture, () =>
        {
            for (var i = 0; i < Messages; i++)
            {
                BrokerFixture.Require(queue.Enqueue(Create(), new SendOptions { TimeToLive = TimeSpan.FromSeconds(i + 1) }).Error);
            }
        });
    }

    [Test]
    [Arguments(1)]
    [Arguments(Messages)]
    public async Task Queue_with_sessions_uses_what_is_counted(int sessions)
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateQueue(new QueueDescription("queue") { RequiresSession = true }));
        var queue = fixture.GetEntity();

        await AssertChargeAsync(fixture, () =>
        {
            for (var i = 0; i < Messages; i++)
            {
                BrokerFixture.Require(queue.Enqueue(Create(), new SendOptions { SessionId = $"session {i % sessions}" }).Error);
            }
        });
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Topic_uses_what_is_counted(bool isLocked)
    {
        var fixture = new TopicFixture();
        for (var i = 0; i < 3; i++)
        {
            var subscription = fixture.Subscribe($"sub-{i}");
            if (isLocked)
            {
                BrokerFixture.Require(subscription.AddConsumer(new AcceptingSink(), new ConsumerOptions(ReceiveMode.PeekLock)))
                    .UpdateCredit(uint.MaxValue, drain: false);
            }
        }

        await AssertChargeAsync(fixture.Broker, () =>
        {
            for (var i = 0; i < Messages; i++)
            {
                fixture.Send(Create());
            }
        });
    }

    /// <summary>The chunks are small, so that the objects around them are a large part of what is counted.</summary>
    [Test]
    [Arguments(100)]
    [Arguments(ChunkedContent.ChunkSize)]
    public async Task Chunks_of_a_topic_use_what_is_counted(int chunkSize)
    {
        var fixture = new TopicFixture();
        fixture.Subscribe("plain");
        fixture.Subscribe("changed", ("rule", TopicFixture.Set("a", "b")));
        var messages = chunkSize == 100 ? Messages / 10 : 100;

        await AssertChargeAsync(fixture.Broker, () =>
        {
            for (var i = 0; i < messages; i++)
            {
                fixture.Send(TestMessages.CreateChunked(new byte[100], ChunkedContent.Split(new byte[chunkSize == 100 ? 2_000 : 1_000_000], chunkSize)));
            }
        });
    }

    [Test]
    [Arguments(null)]
    [Arguments(8)]
    public async Task Session_states_in_a_transaction_use_what_is_counted(int? size)
    {
        var fixture = new TransactionFixture();
        var sessions = fixture.CreateQueue(change: queue => queue with { RequiresSession = true }).Sessions!;
        var held = BrokerFixture.Require(await sessions.AcceptAsync("session", TimeSpan.Zero, CancellationToken.None));
        var transaction = fixture.Begin();
        ReadOnlyMemory<byte>? state = size is { } length ? new byte[length] : default(ReadOnlyMemory<byte>?);

        await AssertChargeAsync(
            fixture.Broker,
            () =>
            {
                for (var i = 0; i < Messages; i++)
                {
                    BrokerFixture.Require(sessions.SetState("session", state, held, transaction));
                }
            },
            () => fixture.End(transaction, commits: false));
    }

    [Test]
    [Arguments(1)]
    [Arguments(Messages)]
    public async Task Cancellations_in_a_transaction_use_what_is_counted(int size)
    {
        var fixture = new TransactionFixture();
        var queue = fixture.CreateQueue();
        var options = new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) };
        var numbers = new long[Messages];
        for (var i = 0; i < Messages; i++)
        {
            numbers[i] = fixture.Send("queue", null, options: options);
        }

        var transaction = fixture.Begin();

        await AssertChargeAsync(
            fixture.Broker,
            () =>
            {
                for (var i = 0; i < Messages; i += size)
                {
                    BrokerFixture.Require(queue.CancelScheduled(numbers.AsSpan(i, size), transaction));
                }
            },
            () => fixture.End(transaction, commits: false));
    }

    private static EncodedMessage Create() => new(new byte[BodySize], default);

    private static async Task AssertChargeAsync(BrokerFixture fixture, Action store, Action? end = null)
    {
        var used = fixture.Memory.UsedInBytes;
        long growth;
        using (Heap.HoldFinalizers())
        {
            var before = Heap.GetLiveBytes();
            store();
            growth = Heap.GetLiveBytes() - before;
        }

        var charged = fixture.Memory.UsedInBytes - used;
        TestContext.Current!.Output.WriteLine(
            $"Heap growth {(double)growth / Messages:F0} bytes per message, counted {(double)charged / Messages:F0}");

        end?.Invoke();

        // The next test measures as well, and something can still refer to this fixture then.
        fixture.Namespace.DeleteQueue("queue");
        fixture.Namespace.DeleteTopic("topic");
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        await Assert.That((double)charged / growth).IsBetween(0.75, 1.25);
    }

    private sealed class AcceptingSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}
