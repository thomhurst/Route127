using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

/// <summary>When memory is given back after a load peak: https://github.com/thomhurst/Route127/issues/183.</summary>
public class MemoryTrimmerTests
{
    private const long Peak = 100 * 1024 * 1024;

    private static readonly TimeSpan OneMillisecond = TimeSpan.FromMilliseconds(1);

    [Test]
    public async Task Drained_budget_is_trimmed_once_when_it_was_idle_for_10_seconds()
    {
        var test = new Fixture();
        await test.DrainAsync();

        test.Clock.Advance(MemoryTrimmer.IdleTime - OneMillisecond);
        await Assert.That(test.Collections).IsEqualTo(0);
        test.Clock.Advance(OneMillisecond);
        await Assert.That(test.Collections).IsEqualTo(1);

        await Assert.That(test.IsIdle).IsTrue();
        test.Clock.Advance(TimeSpan.FromHours(1));
        await Assert.That(test.Collections).IsEqualTo(1);
    }

    // An exception from the timer would end the process.
    [Test]
    public async Task Trim_without_memory_is_tried_again()
    {
        var test = new Fixture();
        await test.DrainAsync();
        test.Collecting = () => throw new OutOfMemoryException();

        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);
        await Assert.That(test.Trimmer.IsPending).IsTrue();

        test.Collecting = null;
        test.Clock.Advance(LockTimer.RetryDelay);
        await Assert.That(test.Collections).IsEqualTo(2);
        await Assert.That(test.IsIdle).IsTrue();
    }

    [Test]
    public async Task Budget_without_a_drained_peak_starts_no_timer()
    {
        var test = new Fixture();
        await Assert.That(test.IsIdle).IsTrue();

        // Exactly 25% of the peak is left.
        test.Budget.Add(Peak);
        await Assert.That(test.IsIdle).IsTrue();
        test.Budget.Release(Peak / 4 * 3);
        await Assert.That(test.IsIdle).IsTrue();

        test.Budget.Release(1);
        await Assert.That(test.Trimmer.IsPending).IsTrue();
    }

    [Test]
    [Arguments(0, false)]
    [Arguments(1, true)]
    public async Task Peak_must_be_over_32_MB(long more, bool isTrimmed)
    {
        var test = new Fixture();
        test.Budget.Add(MemoryTrimmer.MinimumPeak + more);
        test.Budget.Release(MemoryTrimmer.MinimumPeak + more);

        await Assert.That(test.Trimmer.IsPending).IsEqualTo(isTrimmed);
    }

    [Test]
    public async Task Peak_counts_every_kind_of_reservation_and_release()
    {
        var test = new Fixture();
        await Assert.That(test.Budget.TryReserve(Peak / 2)).IsTrue();
        test.Budget.Add(Peak / 2);
        test.Budget.Release(Peak / 2);
        await Assert.That(test.IsIdle).IsTrue();

        test.Budget.Add(-Peak / 4 - 1);

        await Assert.That(test.Trimmer.IsPending).IsTrue();
    }

    [Test]
    public async Task Traffic_postpones_trimming_until_10_seconds_without_any()
    {
        var test = new Fixture();
        await test.DrainAsync();
        for (var i = 0; i < 20; i++)
        {
            test.Clock.Advance(MemoryTrimmer.IdleTime / 2);
            test.Budget.RecordTraffic();
        }

        await Assert.That(test.Collections).IsEqualTo(0);

        // The next ring finds the last message, and the one after it finds none.
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(0);
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);
        await Assert.That(test.IsIdle).IsTrue();
    }

    [Test]
    public async Task New_load_cancels_trimming_until_it_is_drained()
    {
        var test = new Fixture();
        await test.DrainAsync();
        test.Budget.Add(Peak);

        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(0);
        await Assert.That(test.IsIdle).IsTrue();

        await test.ReleaseAsync(Peak);
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);
    }

    [Test]
    public async Task Second_peak_within_a_minute_is_trimmed_when_the_minute_is_over()
    {
        var test = new Fixture();
        await test.DrainAsync();
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);

        await test.DrainAsync();
        test.Clock.Advance(MemoryTrimmer.MinimumInterval - OneMillisecond);
        await Assert.That(test.Collections).IsEqualTo(1);
        test.Clock.Advance(OneMillisecond);

        await Assert.That(test.Collections).IsEqualTo(2);
        await Assert.That(test.IsIdle).IsTrue();
    }

    [Test]
    public async Task Peak_starts_again_after_trimming()
    {
        var test = new Fixture();
        test.Budget.Add(Peak);
        await test.ReleaseAsync(Peak - 1000);
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);

        test.Budget.Release(1000);

        await Assert.That(test.IsIdle).IsTrue();
    }

    [Test]
    public async Task Each_collection_is_logged_once_with_its_duration()
    {
        var logger = new RecordingLogger();
        var test = new Fixture(new MemoryBudget(long.MaxValue) { Logger = logger }) { Pause = TimeSpan.FromMilliseconds(12.34) };
        await test.DrainAsync();
        await Assert.That(logger.Entries).IsEmpty();

        test.Clock.Advance(MemoryTrimmer.IdleTime);
        test.Clock.Advance(TimeSpan.FromHours(1));

        await Assert.That(logger.GetTexts(LogLevel.Information).Single())
            .StartsWith("Gave memory back after a load peak, which stopped the server for 12.3 ms.");
        await Assert.That(logger.Entries.Count).IsEqualTo(1);

        await test.DrainAsync();
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(logger.GetTexts(LogLevel.Information).Length).IsEqualTo(2);
    }

    /// <summary>The broker drops the exceptions of the logger of its host. One in the timer would end the process.</summary>
    [Test]
    public async Task Logger_that_throws_does_not_stop_later_collections()
    {
        var logs = 0;
        var logger = new RecordingLogger { Failure = new InvalidOperationException("broken logger"), Logging = () => logs++ };
        var test = new Fixture(new BrokerFixture(logger: logger).Memory);

        for (var i = 1; i <= 2; i++)
        {
            await test.DrainAsync();
            test.Clock.Advance(MemoryTrimmer.MinimumInterval);

            await Assert.That(test.Collections).IsEqualTo(i);
            await Assert.That(logs).IsEqualTo(i);
            await Assert.That(test.IsIdle).IsTrue();
        }
    }

    [Test]
    public async Task Disposed_trimmer_does_not_collect()
    {
        var test = new Fixture();
        await test.DrainAsync();

        test.Trimmer.Dispose();
        test.Clock.Advance(TimeSpan.FromHours(1));

        await Assert.That(test.Collections).IsEqualTo(0);
    }

    /// <summary>
    /// A release just before the server stops can start the timer after it was disposed. The timer of the system then returns
    /// false. An exception on that thread would end the process of the host.
    /// </summary>
    [Test]
    public async Task Timer_can_be_started_after_the_trimmer_was_disposed()
    {
        var trimmer = new MemoryTrimmer(new MemoryBudget(long.MaxValue), TimeProvider.System, () => TimeSpan.Zero);
        trimmer.Dispose();

        await Assert.That(((IThreadPoolWorkItem)trimmer).Execute).ThrowsNothing();
    }

    [Test]
    public async Task Budget_without_a_trimmer_starts_no_timer()
    {
        var fixture = new BrokerFixture();
        fixture.Memory.Add(Peak);
        fixture.Memory.RecordTraffic();
        fixture.Memory.Release(Peak);

        await Assert.That(fixture.Memory.Trimmer).IsNull();
        await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    [Arguments("send")]
    [Arguments("send to a topic without subscriptions")]
    [Arguments("send via a queue")]
    [Arguments("send via a topic")]
    [Arguments("deliver")]
    [Arguments("receive deferred")]
    public async Task Sending_and_delivering_messages_are_traffic(string action)
    {
        var broker = new BrokerFixture();
        broker.CreateQueue();
        broker.CreateTopic();
        var queue = broker.GetEntity();
        Action act;
        switch (action)
        {
            case "send":
                act = () => BrokerFixture.Require(BrokerFixture.Send(queue));
                break;
            case "send via a queue":
                act = () => BrokerFixture.Require(
                    ((MessageEntity)queue).AddTransfer("queue", TestMessages.CreateText("body"), default));
                break;
            case "send via a topic":
                act = () => BrokerFixture.Require(
                    ((TopicEntity)broker.GetEntity("topic")).AddTransfer("queue", TestMessages.CreateText("body"), default));
                break;
            case "deliver":
                BrokerFixture.Require(BrokerFixture.Send(queue));
                act = () => BrokerFixture.Receive(queue, credit: 1);
                break;
            case "receive deferred":
                BrokerFixture.Require(BrokerFixture.Send(queue));
                var delivery = BrokerFixture.Receive(queue, credit: 1, ReceiveMode.PeekLock).Sink.Deliveries[0];
                BrokerFixture.Require(queue.Settle(delivery.LockToken, new Settlement(SettlementKind.Defer)));
                act = () => BrokerFixture.Require(
                    queue.ReceiveBySequenceNumber([delivery.SequenceNumber], ReceiveMode.PeekLock, null, new OutgoingDelivery[1]));
                break;
            default:
                act = () => BrokerFixture.Require(BrokerFixture.Send(broker.GetEntity("topic")));
                break;
        }

        var test = new Fixture(broker.Memory);
        await test.DrainAsync();

        act();
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(0);
        test.Clock.Advance(MemoryTrimmer.IdleTime);
        await Assert.That(test.Collections).IsEqualTo(1);
    }

    [Test]
    public async Task Looking_at_messages_is_not_traffic()
    {
        var broker = new BrokerFixture();
        broker.CreateQueue();
        var queue = broker.GetEntity();
        BrokerFixture.Require(BrokerFixture.Send(queue));
        var test = new Fixture(broker.Memory);
        await test.DrainAsync();

        BrokerFixture.Peek(queue);
        test.Clock.Advance(MemoryTrimmer.IdleTime);

        await Assert.That(test.Collections).IsEqualTo(1);
    }

    [Test]
    public async Task Watching_the_budget_does_not_allocate()
    {
        var test = new Fixture();

        var allocated = Allocations.Measure(() =>
        {
            test.Budget.TryReserve(1000);
            test.Budget.RecordTraffic();
            test.Budget.Release(1000);
        });

        await Assert.That(allocated).IsEqualTo(0);
    }

    /// <summary>Releases on several threads never leave a drained budget without a timer.</summary>
    [Test]
    public async Task Parallel_releases_start_one_timer()
    {
        var test = new Fixture();
        const int Threads = 8;
        const int Steps = 10_000;
        var step = Peak / (Threads * Steps);
        test.Budget.Add(step * Threads * Steps);

        await Task.WhenAll(Enumerable.Range(0, Threads).Select(_ => Task.Run(() =>
        {
            for (var i = 0; i < Steps; i++)
            {
                test.Budget.Release(step);
            }
        })));
        await test.WaitForTimerAsync(changes: 1);
        test.Clock.Advance(MemoryTrimmer.IdleTime);

        await Assert.That(test.Collections).IsEqualTo(1);
        await Assert.That(test.Timer.Changes).IsEqualTo(1);
    }

    private sealed class Fixture
    {
        private readonly RecordingTimers _timers;

        public Fixture(MemoryBudget? budget = null)
        {
            Budget = budget ?? new MemoryBudget(long.MaxValue);
            _timers = new RecordingTimers(Clock);
            Trimmer = new MemoryTrimmer(Budget, _timers, () =>
            {
                Collections++;
                Collecting?.Invoke();
                return Pause;
            });
        }

        public FakeTimeProvider Clock { get; } = new();

        public MemoryBudget Budget { get; }

        public MemoryTrimmer Trimmer { get; }

        public int Collections { get; private set; }

        /// <summary>Runs during each collection.</summary>
        public Action? Collecting { get; set; }

        /// <summary>How long each collection says that it took.</summary>
        public TimeSpan Pause { get; init; }

        public RecordingTimers.RecordedTimer Timer => _timers.Created.Single();

        /// <summary>Whether no timer runs or is about to.</summary>
        public bool IsIdle => !Trimmer.IsPending && !Timer.IsSet;

        public async Task DrainAsync()
        {
            Budget.Add(Peak);
            await ReleaseAsync(Peak);
        }

        /// <summary>Releases bytes, and waits until that has started the timer.</summary>
        public async Task ReleaseAsync(long bytes)
        {
            var changes = Timer.Changes;
            Budget.Release(bytes);
            await WaitForTimerAsync(changes + 1);
        }

        /// <summary>Another thread sets the timer, because the one that releases can hold a lock.</summary>
        public async Task WaitForTimerAsync(int changes)
        {
            using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (Timer.Changes < changes || !Timer.IsSet)
            {
                await Task.Delay(1, limit.Token);
            }
        }
    }
}
