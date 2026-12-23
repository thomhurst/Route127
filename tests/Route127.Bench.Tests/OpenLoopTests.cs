using Microsoft.Extensions.Time.Testing;
using Route127.Bench.Load;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

public class OpenLoopTests
{
    [Test]
    public async Task A_stalled_sender_shows_the_delay_of_every_message_that_waited()
    {
        var time = new FakeTimeProvider();
        var stall = new TaskCompletionSource();
        var latencies = new List<TimeSpan>();

        // One message every 100 ms, one at a time. The first send hangs.
        var loop = new OpenLoop(time, slots: 1, _ => Task.CompletedTask, (_, _) => ValueTask.CompletedTask);
        var start = time.GetTimestamp();
        var run = loop.RunAsync(
            start,
            countLateFrom: start,
            end: start + time.TimestampFrequency,
            operationsPerSecond: 10,
            async intended =>
            {
                await stall.Task;
                latencies.Add(time.GetElapsedTime(intended));
            },
            stop: CancellationToken.None,
            CancellationToken.None);

        time.Advance(TimeSpan.FromSeconds(1));
        stall.SetResult();
        await run;

        // Measured from the real send, nine of these would be zero.
        await Assert.That(latencies.Select(latency => latency.TotalMilliseconds))
            .IsEquivalentTo([1_000.0, 900, 800, 700, 600, 500, 400, 300, 200, 100]);

        // The first send may have started before the clock moved.
        await Assert.That(loop.Late).IsGreaterThanOrEqualTo(9);
    }

    [Test]
    public async Task Returns_to_the_caller_while_no_wait_yields()
    {
        // The caller reads the CPU time at the start of the measurement. A busy wait completes synchronously, and so does
        // everything else that the loop waits for at a high rate.
        var time = new FakeTimeProvider();
        using var callerContinued = new ManualResetEventSlim();
        var sawCaller = false;
        var start = time.GetTimestamp();
        var loop = new OpenLoop(time, slots: 1, _ => Task.CompletedTask, (_, _) =>
        {
            sawCaller = callerContinued.Wait(TestWait.Limit);
            return ValueTask.CompletedTask;
        });

        var run = loop.RunAsync(start, start, start + time.TimestampFrequency, 1, _ => Task.CompletedTask, CancellationToken.None, CancellationToken.None);
        callerContinued.Set();
        await run;

        await Assert.That(sawCaller).IsTrue();
    }

    [Test]
    public async Task A_send_that_waits_for_a_full_server_is_late()
    {
        var time = new FakeTimeProvider();
        var start = time.GetTimestamp();
        var loop = new OpenLoop(
            time,
            slots: 10,
            _ =>
            {
                time.Advance(TimeSpan.FromMilliseconds(5));
                return Task.CompletedTask;
            },
            (_, _) => ValueTask.CompletedTask);

        await loop.RunAsync(start, start, start + time.TimestampFrequency, 1, _ => Task.CompletedTask, CancellationToken.None, CancellationToken.None);

        await Assert.That(loop.Late).IsEqualTo(1);
    }

    [Test]
    public async Task Keeps_to_the_rate_of_the_clock()
    {
        var time = new FakeTimeProvider();
        var intended = new List<double>();
        var waited = new List<long>();
        var start = time.GetTimestamp();
        var loop = new OpenLoop(time, slots: 1_000, _ => Task.CompletedTask, (timestamp, _) =>
        {
            waited.Add(timestamp);
            time.Advance(time.GetElapsedTime(time.GetTimestamp(), timestamp));
            return ValueTask.CompletedTask;
        });

        await loop.RunAsync(
            start,
            countLateFrom: start,
            end: start + time.TimestampFrequency,
            operationsPerSecond: 3,
            timestamp =>
            {
                lock (intended)
                {
                    intended.Add(time.GetElapsedTime(start, timestamp).TotalSeconds);
                }

                return Task.CompletedTask;
            },
            stop: CancellationToken.None,
            CancellationToken.None);

        await Assert.That(intended.Order().Select(seconds => Math.Round(seconds, 3))).IsEquivalentTo([0, 0.333, 0.667]);
        await Assert.That(waited.Count).IsEqualTo(3);
    }

    [Test]
    public async Task Does_not_count_late_sends_of_the_warm_up()
    {
        var time = new FakeTimeProvider();
        var start = time.GetTimestamp();
        var loop = new OpenLoop(time, slots: 1, _ => Task.CompletedTask, (_, _) => ValueTask.CompletedTask);
        time.Advance(TimeSpan.FromSeconds(10));

        await loop.RunAsync(
            start,
            countLateFrom: start + (time.TimestampFrequency / 2),
            end: start + time.TimestampFrequency,
            operationsPerSecond: 10,
            _ => Task.CompletedTask,
            stop: CancellationToken.None,
            CancellationToken.None);

        await Assert.That(loop.Late).IsEqualTo(5);
    }

    [Test]
    public async Task An_error_in_the_loop_still_waits_for_the_running_sends()
    {
        var time = new FakeTimeProvider();
        var finish = new TaskCompletionSource();
        var refused = new TaskCompletionSource();
        var admitted = 0;
        var loop = new OpenLoop(
            time,
            slots: 2,
            _ =>
            {
                if (++admitted < 2)
                {
                    return Task.CompletedTask;
                }

                refused.SetResult();
                throw new InvalidOperationException("The second send was not admitted.");
            },
            (_, _) => ValueTask.CompletedTask);

        var start = time.GetTimestamp();
        var run = loop.RunAsync(
            start,
            countLateFrom: start,
            end: start + time.TimestampFrequency,
            operationsPerSecond: 2,
            async _ =>
            {
                await finish.Task;
                throw new IOException("The send failed too.");
            },
            stop: CancellationToken.None,
            CancellationToken.None);

        await refused.Task;
        await Assert.That(run.IsCompleted).IsFalse();
        finish.SetResult();

        var exception = await Assert.That(() => run).Throws<InvalidOperationException>();
        await Assert.That(exception!.Message).IsEqualTo("The second send was not admitted.");
    }
}
