using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Load;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

public class LoadRunTests
{
    [Test]
    public async Task Five_seconds_of_load_lose_nothing()
    {
        var outcome = await RunAsync(new InMemoryTarget(), CreateOptions("peek-lock-complete") with { Duration = TimeSpan.FromSeconds(5) });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(ValueOf(outcome, "messages")).IsGreaterThan(0);
    }

    [Test]
    [Arguments("send-single")]
    [Arguments("send-batch")]
    [Arguments("receive-and-delete")]
    [Arguments("fan-out-10")]
    public async Task Stops_after_the_requested_number_of_messages(string preset)
    {
        var outcome = await RunAsync(new InMemoryTarget(), CreateOptions(preset) with { Messages = 5_000 });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(ValueOf(outcome, "messages")).IsGreaterThanOrEqualTo(5_000);
    }

    [Test]
    [Arguments(LoadMode.Throughput)]
    [Arguments(LoadMode.Latency)]
    public async Task Each_client_uses_one_of_the_queues(object mode)
    {
        var target = new InMemoryTarget();

        var outcome = await RunAsync(target, CreateOptions("peek-lock-complete") with
        {
            Mode = (LoadMode)mode,
            Messages = 1_000,
            Rate = 5_000,
            Clients = 6,
            Queues = 3,
        });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(target.SentTo.Keys).IsEquivalentTo(["bench-queue-0", "bench-queue-1", "bench-queue-2"]);
    }

    [Test]
    public async Task Held_messages_are_sent_first_and_not_measured()
    {
        var heldAtFirstSend = -1;
        InMemoryTarget target = null!;
        target = new InMemoryTarget
        {
            BeforeSend = () =>
            {
                Interlocked.CompareExchange(ref heldAtFirstSend, target.Held, -1);
                return Task.CompletedTask;
            },
        };

        var outcome = await RunAsync(target, CreateOptions("peek-lock-complete") with { Messages = 1_000, Held = 200 });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(heldAtFirstSend).IsEqualTo(200);
        await Assert.That(target.Held).IsEqualTo(200);
    }

    [Test]
    public async Task A_target_without_the_queue_for_held_messages_is_unsupported()
    {
        var target = new InMemoryTarget { BeforeHeldSend = () => throw new NotSupportedException("no such queue") };

        await Assert.That(() => RunAsync(target, CreateOptions("peek-lock-complete") with { Messages = 1, Held = 200 }))
            .Throws<UnsupportedTargetException>()
            .WithMessageContaining("on bench-held-queue").And.WithMessageContaining("no such queue");
    }

    [Test]
    public async Task Another_error_while_sending_the_held_messages_fails_the_run()
    {
        var target = new InMemoryTarget { BeforeHeldSend = () => throw new IOException("connection reset") };

        var outcome = await RunAsync(target, CreateOptions("peek-lock-complete") with { Messages = 1, Held = 200 });

        await Assert.That(outcome.Failure!).Contains("connection reset");
    }

    [Test]
    public async Task Losing_one_message_fails_the_run()
    {
        // The rate and the duration give 200 messages. The limits are far away until every send has finished and all but the
        // lost message have arrived, and only then does the clock move towards them. A pause of the machine therefore cannot
        // look like a loss or a slow send.
        const int Sent = 200;
        var time = new FakeTimeProvider();
        var target = new InMemoryTarget { Drop = number => number == 100 };
        var options = CreateOptions("receive-and-delete") with
        {
            Mode = LoadMode.Latency,
            Rate = 100,
            Duration = TimeSpan.FromSeconds(2),
            DrainLimit = FakeClockRun.FarLimit,
        };

        var outcome = await FakeClockRun.RunAsync(target, options, time, load =>
            load.IsDraining && target.Delivered == Sent - 1 ? FakeClockRun.LargeStep : FakeClockRun.SmallStep);

        await Assert.That(outcome.Failure).IsEqualTo($"1 of {Sent} accepted messages were lost");
    }

    /// <summary>The machine can stop the tool and the server together. The server could not deliver anything in that time.</summary>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_pause_of_the_tool_and_the_server_is_not_a_loss(bool whileMeasuring, CancellationToken ct)
    {
        // The first messages stay under way over the pause: before the end of the measurement, or after it. The clock moves
        // only when the run waits for it, so the pause always falls in the intended phase.
        var time = new TimerSignalTimeProvider();
        var isSending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var target = new InMemoryTarget
        {
            BeforeSend = () =>
            {
                isSending.TrySetResult();
                return resumed.Task;
            },
        };
        var options = CreateOptions("receive-and-delete") with
        {
            Messages = whileMeasuring ? 100 : null,
            Duration = TimeSpan.FromSeconds(1),
            DrainLimit = TimeSpan.FromDays(1),
        };
        var run = new LoadRun(target, options, time, (timestamp, token) => FakeClockRun.WaitAsync(time, timestamp, token), () => null)
            .RunAsync(ct);
        await isSending.Task.WaitAsync(ct);
        if (!whileMeasuring)
        {
            // The first timer is the duration. After it, the run waits for the sends.
            await time.WaitForNextTimerAsync(ct);
            time.Advance(options.Duration);
        }

        await time.WaitForNextTimerAsync(ct);
        time.Advance(options.DrainLimit * 10);

        // The run has looked once after the pause when it waits again, or when it has given up.
        await Task.WhenAny(time.WaitForNextTimerAsync(ct), run);
        resumed.SetResult();
        while (!run.IsCompleted)
        {
            time.Advance(TimeSpan.FromMilliseconds(5));
            await Task.Delay(1, ct);
        }

        await Assert.That((await run).Failure).IsEqualTo(whileMeasuring ? null : "no message was measured");
    }

    [Test]
    public async Task A_server_that_stops_delivering_ends_the_run()
    {
        var outcome = await RunAsync(
            new InMemoryTarget { Drop = number => number > 100 },
            CreateOptions("receive-and-delete") with { Messages = 1_000, DrainLimit = TimeSpan.FromMilliseconds(200) });

        await Assert.That(outcome.Failure!).EndsWith(" accepted messages were lost");
    }

    [Test]
    public async Task An_error_while_the_receivers_stop_fails_the_run()
    {
        var outcome = await RunAsync(
            new InMemoryTarget { ErrorOnStop = new InvalidOperationException("broken") },
            CreateOptions("receive-and-delete") with { Messages = 1_000 });

        await Assert.That(outcome.Failure!).Contains("broken");
    }

    [Test]
    public async Task A_failed_send_ends_an_open_loop_at_once()
    {
        var sends = 0;
        var target = new InMemoryTarget
        {
            BeforeSend = () => Interlocked.Increment(ref sends) == 50 ? throw new InvalidOperationException("broken") : Task.CompletedTask,
        };

        // The test would run for an hour if the error did not end the loop.
        var outcome = await RunAsync(target, CreateOptions("send-single") with
        {
            Mode = LoadMode.Latency,
            Rate = 1_000,
            Duration = TimeSpan.FromHours(1),
        }).WaitAsync(TestWait.Limit);

        await Assert.That(outcome.Failure!).Contains("broken");
    }

    [Test]
    public async Task Receiving_one_message_twice_fails_the_run()
    {
        // The quiet period passes only after the receivers have processed every copy.
        var target = new InMemoryTarget { Duplicate = 100 };
        var options = CreateOptions("receive-and-delete") with
        {
            Messages = 1_000,
            DrainLimit = FakeClockRun.FarLimit,
            QuietPeriod = FakeClockRun.FarLimit,
        };

        var outcome = await FakeClockRun.RunAsync(target, options, new FakeTimeProvider(), load =>
            load.IsDraining && target.Delivered == target.Enqueued ? FakeClockRun.LargeStep : FakeClockRun.SmallStep);

        await Assert.That(outcome.Failure).IsEqualTo("1 messages were received more than once");
    }

    [Test]
    public async Task A_target_that_refuses_the_first_send_is_unsupported()
    {
        var target = new InMemoryTarget { BeforeSend = () => throw new NotSupportedException("no topics yet") };

        await Assert.That(() => RunAsync(target, CreateOptions("fan-out-10")))
            .Throws<UnsupportedTargetException>()
            .WithMessageContaining("cannot run the preset fan-out-10 on bench-topic").And.WithMessageContaining("no topics yet");
    }

    [Test]
    public async Task Another_error_on_the_first_send_fails_the_run()
    {
        var target = new InMemoryTarget { BeforeSend = () => throw new IOException("connection refused") };

        var outcome = await RunAsync(target, CreateOptions("fan-out-10"));

        await Assert.That(outcome.Failure!).Contains("connection refused");
    }

    [Test]
    public async Task An_error_during_the_run_fails_it()
    {
        var sends = 0;
        var target = new InMemoryTarget
        {
            BeforeSend = () => Interlocked.Increment(ref sends) == 5_000 ? throw new InvalidOperationException("broken") : Task.CompletedTask,
        };

        var outcome = await RunAsync(target, CreateOptions("receive-and-delete"));

        await Assert.That(outcome.Failure!).Contains("broken");
    }

    [Test]
    public async Task Latency_includes_the_wait_behind_a_stalled_server()
    {
        // The server stops answering one second into the measurement, and continues two seconds later. When the machine stops
        // the sends for a while too, they only get later, and each assertion is a lower bound.
        var (outcome, _) = await RunWithStallAsync(
            CreateOptions("send-single") with
            {
                Mode = LoadMode.Latency,
                Rate = 100,
                Duration = TimeSpan.FromSeconds(4),
                InFlight = 1,
            },
            stallFrom: TimeSpan.FromSeconds(1),
            stallUntil: TimeSpan.FromSeconds(3));

        // Half of the 400 messages waited for up to two seconds, evenly spread, although only two of them were really
        // being sent during the stall. The other half was on time.
        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(ValueOf(outcome, "latency-max")).IsGreaterThan(1_900_000);
        await Assert.That(ValueOf(outcome, "latency-p90")).IsGreaterThan(1_400_000);
        await Assert.That(ValueOf(outcome, "late-sends")).IsGreaterThan(150);
    }

    [Test]
    [Arguments("send-single")]
    [Arguments("receive-and-delete")]
    public async Task Throughput_of_an_open_loop_includes_what_finishes_after_the_duration(string preset)
    {
        var (outcome, end) = await RunWithStallAsync(
            CreateOptions(preset) with
            {
                Mode = LoadMode.Latency,
                Rate = 100,
                Duration = TimeSpan.FromSeconds(2),
                InFlight = 1,
            },
            stallFrom: TimeSpan.FromSeconds(1),
            stallUntil: TimeSpan.FromSeconds(5));

        // All 200 messages count. The last ones finished after five seconds at the earliest, and before the end of the run.
        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(ValueOf(outcome, "messages")).IsEqualTo(200);
        await Assert.That(ValueOf(outcome, "throughput")).IsGreaterThanOrEqualTo(200 / end.TotalSeconds).And.IsLessThanOrEqualTo(40);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_stall_that_ends_the_measurement_early_fails_the_run(bool openLoop)
    {
        // The server stalls after some messages were measured. It continues after the tool gave up, so every accepted message
        // still arrives.
        var time = new TimerSignalTimeProvider();
        var stall = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var isStalled = false;
        var readings = 0;
        int? deliveredBefore = null;
        var target = new InMemoryTarget { BeforeSend = () => Volatile.Read(ref isStalled) ? stall.Task : Task.CompletedTask };
        var options = CreateOptions("receive-and-delete") with
        {
            Mode = openLoop ? LoadMode.Latency : LoadMode.Throughput,
            Rate = 100,
            Messages = 1_000_000_000,
            DrainLimit = FakeClockRun.FarLimit,
        };

        var outcome = await FakeClockRun.RunAsync(target, options, time, NextStep, () =>
        {
            Interlocked.Increment(ref readings);
            return null;
        });

        await Assert.That(outcome.Failure!).StartsWith("only ").And.EndsWith(" of 1000000000 requested messages were measured");

        TimeSpan NextStep(LoadRun load)
        {
            // The second reading is at the end of the measurement.
            if (Volatile.Read(ref readings) == 2)
            {
                stall.TrySetResult();
                return FakeClockRun.SmallStep;
            }

            if (isStalled)
            {
                return FakeClockRun.LargeStep;
            }

            // The run waits for the clock only after the start of the measurement. More of these messages than there are
            // receivers were therefore measured.
            if (time.CreatedTimers > 0)
            {
                deliveredBefore ??= target.Delivered;
                Volatile.Write(ref isStalled, target.Delivered >= deliveredBefore + 100);
            }

            return FakeClockRun.SmallStep;
        }
    }

    [Test]
    public async Task Time_between_the_sends_of_a_slow_rate_is_not_a_stall()
    {
        // A batch of 100 messages every four hours. That is longer than each time limit of the run. The clock moves fast only
        // between the batches, when every message that was due has arrived.
        const int Batch = 100;
        const int Messages = 3 * Batch;
        var interval = TimeSpan.FromHours(4);
        var time = new FakeTimeProvider();
        var start = time.GetTimestamp();
        var target = new InMemoryTarget();
        var options = CreateOptions("send-batch") with
        {
            Mode = LoadMode.Latency,
            Rate = Batch / interval.TotalSeconds,
            Messages = Messages,
            Duration = TimeSpan.FromMilliseconds(100),
            DrainLimit = TimeSpan.FromHours(2),
        };

        var outcome = await FakeClockRun.RunAsync(target, options, time, load =>
        {
            var due = ((int)(time.GetElapsedTime(start) / interval) + 1) * Batch;
            var isBetweenBatches = due < Messages && target.Delivered == due && load.UnderWay == 0;
            return isBetweenBatches ? FakeClockRun.LargeStep : FakeClockRun.SmallStep;
        });

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(ValueOf(outcome, "messages")).IsEqualTo(300);
    }

    [Test]
    public async Task A_soak_samples_the_memory()
    {
        // The clock reaches the end of the measurement only after a sample that is later than the first measured messages. An
        // hour is far away for small steps, and the timer of the samples does not fire too often in one large step.
        var time = new TimerSignalTimeProvider();
        var target = new InMemoryTarget();
        var readings = 0;
        int? deliveredBefore = null;
        int? readingsBefore = null;
        var hasEnded = false;
        var options = CreateOptions("receive-and-delete") with
        {
            Mode = LoadMode.Soak,
            Duration = TimeSpan.FromHours(1),
            SampleInterval = TimeSpan.FromMilliseconds(100),
            DrainLimit = FakeClockRun.FarLimit,
        };

        var outcome = await FakeClockRun.RunAsync(target, options, time, NextStep, () =>
        {
            Interlocked.Increment(ref readings);
            return null;
        });

        await Assert.That(outcome.MemorySamples!.Count).IsGreaterThan(1);
        await Assert.That(outcome.MemorySamples![^1].Messages).IsGreaterThan(0);
        await Assert.That(outcome.MemorySamples!.All(sample => sample.ToolWorkingSetBytes > 0)).IsTrue();

        TimeSpan NextStep(LoadRun load)
        {
            // The first reading is before the measurement, and the second one is the first sample.
            var read = Volatile.Read(ref readings);
            if (read < 2 || hasEnded)
            {
                return FakeClockRun.SmallStep;
            }

            // More of these messages than there are receivers were measured.
            deliveredBefore ??= target.Delivered;
            if (target.Delivered >= deliveredBefore + 100)
            {
                readingsBefore ??= Volatile.Read(ref readings);
            }

            // One timer is for the samples, and one for the end. Another large step could pass the limit of the sends.
            hasEnded = read > readingsBefore && time.CreatedTimers >= 2;
            return hasEnded ? options.Duration : FakeClockRun.SmallStep;
        }
    }

    [Test]
    public async Task A_throughput_run_samples_its_message_count_only_when_asked()
    {
        var options = CreateOptions("peek-lock-complete") with { Messages = 1_000 };
        var before = DateTimeOffset.UtcNow;

        var sampled = await RunAsync(new InMemoryTarget(), options with { SampleInterval = TimeSpan.FromMilliseconds(10) });
        var plain = await RunAsync(new InMemoryTarget(), options);

        var first = sampled.MemorySamples![0];
        await Assert.That(DateTimeOffset.UnixEpoch.AddSeconds(first.UnixSeconds!.Value)).IsBetween(before.AddSeconds(-1), DateTimeOffset.UtcNow.AddSeconds(1));
        await Assert.That(sampled.MemorySamples!.Select(sample => sample.Messages)).IsInOrder();
        // The memory is for a soak. Here it would only add rows to the summaries.
        await Assert.That(sampled.Metrics.Any(metric => metric.Name.StartsWith("server-rss", StringComparison.Ordinal))).IsFalse();
        await Assert.That(plain.MemorySamples).IsNull();
    }

    internal static LoadOptions CreateOptions(string preset) => new()
    {
        Mode = LoadMode.Throughput,
        Preset = preset,
        Entity = Preset.All.Single(item => item.Name == preset).DefaultEntity,
        MessageBytes = 256,
        WarmUp = TimeSpan.Zero,
        QuietPeriod = TimeSpan.FromMilliseconds(100),
        Clients = 2,
        InFlight = 4,
    };

    internal static double ValueOf(LoadOutcome outcome, string metric) => outcome.Metrics.Single(item => item.Name == metric).Value!.Value;

    private static Task<LoadOutcome> RunAsync(ILoadTarget target, LoadOptions options) =>
        new LoadRun(target, options, TimeProvider.System, OpenLoop.WaitPreciselyAsync, () => null).RunAsync(CancellationToken.None);

    /// <summary>
    /// Runs on a fake clock with a server that answers no send between two moments of the run. Also returns how long the run
    /// took on that clock.
    /// </summary>
    private static async Task<(LoadOutcome Outcome, TimeSpan End)> RunWithStallAsync(LoadOptions options, TimeSpan stallFrom, TimeSpan stallUntil)
    {
        var time = new FakeTimeProvider();
        var stall = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var start = time.GetTimestamp();
        var target = new InMemoryTarget
        {
            BeforeSend = () => time.GetElapsedTime(start) >= stallFrom ? stall.Task : Task.CompletedTask,
        };

        var outcome = await FakeClockRun.RunAsync(target, options with { DrainLimit = FakeClockRun.FarLimit }, time, _ =>
        {
            if (time.GetElapsedTime(start) >= stallUntil)
            {
                stall.TrySetResult();
            }

            return FakeClockRun.SmallStep;
        });
        return (outcome, time.GetElapsedTime(start));
    }

    /// <summary>A controlled clock that tells when the run has started to wait for it.</summary>
    private sealed class TimerSignalTimeProvider : FakeTimeProvider
    {
        private readonly SemaphoreSlim _created = new(0);

        /// <summary>How many timers there were, without those that <see cref="WaitForNextTimerAsync"/> has waited for.</summary>
        public int CreatedTimers => _created.CurrentCount;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            _created.Release();
            return timer;
        }

        /// <summary>Waits for one more timer than the calls before.</summary>
        public Task WaitForNextTimerAsync(CancellationToken cancellationToken) => _created.WaitAsync(cancellationToken);
    }
}
