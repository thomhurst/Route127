using System.Diagnostics;
using System.Text;
using Route127.Azure.Server.Logging;

namespace Route127.Azure.Server.Tests.Logging;

public class LogQueueTests
{
    private const int Capacity = LogLine.MaxLength + 1;

    private static readonly TimeSpan LongLimit = TimeSpan.FromSeconds(30);

    [Test]
    public async Task Dispose_writes_the_waiting_lines_in_order()
    {
        var output = new BlockingWriter();
        var queue = new LogQueue(output, new FixedClock(), LongLimit);

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        queue.Enqueue(Line("second"));
        queue.Enqueue(Line("third"));
        output.Continue();
        queue.Dispose();

        await Assert.That(output.Text).IsEqualTo("first\nsecond\nthird\n");
    }

    [Test]
    public async Task A_blocked_output_drops_lines_above_the_limit_and_then_reports_their_number()
    {
        var output = new BlockingWriter();
        var queue = new LogQueue(output, new FixedClock(), LongLimit, Capacity);
        var half = new string('x', Capacity / 2);

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        // One line of this length fits, and two do not. These calls return although the output is blocked.
        queue.Enqueue(Line(half));
        queue.Enqueue(Line(half));
        queue.Enqueue(Line("short, but after a dropped line"));
        output.Continue();
        queue.Dispose();

        await Assert.That(output.Text).IsEqualTo(
            $"first\n{half}\n{FixedClock.Text} Warning Route127.Azure.Server.Logging.LogQueue: " +
            "Dropped 2 log lines, because the output was too slow or failed. Count=2\n");
    }

    [Test]
    public async Task Lines_are_accepted_again_after_the_report()
    {
        var output = new BlockingWriter();
        var queue = new LogQueue(output, new FixedClock(), LongLimit, Capacity);

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        queue.Enqueue(Line(new string('x', Capacity - 1)));
        queue.Enqueue(Line("dropped"));
        output.Continue();
        output.WaitForText("Count=1\n");
        queue.Enqueue(Line("last"));
        queue.Dispose();

        await Assert.That(output.Text).EndsWith("Count=1\nlast\n");
    }

    [Test]
    public async Task The_report_has_the_time_of_the_first_dropped_line()
    {
        var output = new BlockingWriter();
        var clock = new FixedClock();
        var queue = new LogQueue(output, clock, LongLimit, Capacity);

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        queue.Enqueue(Line(new string('x', Capacity - 1)));
        queue.Enqueue(Line("dropped"));
        clock.Advance(TimeSpan.FromHours(1));
        queue.Enqueue(Line("dropped later"));
        output.Continue();
        queue.Dispose();

        await Assert.That(output.Text).Contains($"\n{FixedClock.Text} Warning ").And.EndsWith("Count=2\n");
    }

    [Test]
    public async Task A_failed_write_counts_as_dropped_lines_and_does_not_stop_the_queue()
    {
        var output = new BlockingWriter { Failures = 1 };
        var queue = new LogQueue(output, new FixedClock(), LongLimit) { RetryDelay = TimeSpan.Zero };

        queue.Enqueue(Line("lost"));
        output.WaitForWrite();
        queue.Enqueue(Line("second"));
        output.Continue();
        queue.Dispose();

        // The report starts with a line break, because the failed write can have ended inside a line.
        await Assert.That(output.Text).StartsWith($"\n{FixedClock.Text} Warning ").And.EndsWith("Count=1\nsecond\n");
    }

    [Test]
    public async Task Lost_lines_are_reported_without_another_event()
    {
        var output = new BlockingWriter { Failures = 2 };
        using var queue = new LogQueue(output, new FixedClock(), LongLimit) { RetryDelay = TimeSpan.FromMilliseconds(1) };

        output.Continue();
        queue.Enqueue(Line("lost"));
        // The line fails, and so does the first report. Nothing else is logged, and the queue stays open.
        output.WaitForText("Count=1\n");

        await Assert.That(output.Writes).IsEqualTo(3);
    }

    [Test]
    public async Task A_failing_output_does_not_keep_the_buffers()
    {
        var output = new BlockingWriter { Failures = int.MaxValue };
        using var queue = new LogQueue(output, new FixedClock(), LongLimit)
        {
            RetryDelay = TimeSpan.FromMilliseconds(1),
            IdleLimit = LongLimit,
        };

        queue.Enqueue(Line("lost"));
        output.WaitForWrite();
        await Assert.That(queue.BufferSize).IsGreaterThan(0);
        output.Continue();

        await Assert.That(SpinWait.SpinUntil(() => queue.BufferSize == 0, LongLimit)).IsTrue();
    }

    [Test]
    public async Task An_output_that_always_fails_is_not_tried_for_each_line()
    {
        var output = new BlockingWriter { Failures = int.MaxValue };
        var queue = new LogQueue(output, new FixedClock(), LongLimit) { RetryDelay = LongLimit };

        output.Continue();
        queue.Enqueue(Line("first"));
        await Assert.That(queue.Flush(LongLimit)).IsTrue();

        for (var i = 0; i < 1000; i++)
        {
            queue.Enqueue(Line("next"));
        }

        await Assert.That(output.Writes).IsEqualTo(1);

        // Does not wait for the retry delay, and tries once more.
        queue.Dispose();

        await Assert.That(output.Writes).IsEqualTo(2);
    }

    [Test]
    public async Task Flush_waits_for_the_lines_before_it()
    {
        var output = new BlockingWriter();
        using var queue = new LogQueue(output, new FixedClock(), LongLimit);

        await Assert.That(queue.Flush(TimeSpan.Zero)).IsTrue();

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        queue.Enqueue(Line("second"));
        await Assert.That(queue.Flush(TimeSpan.FromMilliseconds(20))).IsFalse();

        output.Continue();
        await Assert.That(queue.Flush(LongLimit)).IsTrue();
        await Assert.That(output.Text).IsEqualTo("first\nsecond\n");
    }

    [Test]
    public async Task Buffers_are_kept_between_writes_and_never_exceed_the_limit()
    {
        using var queue = new LogQueue(TextWriter.Null, new FixedClock(), LongLimit, Capacity) { IdleLimit = LongLimit };
        var line = Line(new string('x', Capacity - 1));

        for (var i = 0; i < 4; i++)
        {
            queue.Enqueue(line);
            await Assert.That(queue.Flush(LongLimit)).IsTrue();
        }

        await Assert.That(queue.BufferSize).IsEqualTo(2 * Capacity);
    }

    [Test]
    public async Task An_idle_queue_gives_back_its_buffers()
    {
        var output = new BlockingWriter();
        using var queue = new LogQueue(output, new FixedClock(), LongLimit) { IdleLimit = TimeSpan.FromMilliseconds(1) };

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        await Assert.That(queue.BufferSize).IsGreaterThan(0);
        output.Continue();

        await Assert.That(SpinWait.SpinUntil(() => queue.BufferSize == 0, LongLimit)).IsTrue();

        queue.Enqueue(Line("second"));
        await Assert.That(queue.Flush(LongLimit)).IsTrue();
        await Assert.That(output.Text).IsEqualTo("first\nsecond\n");
    }

    [Test]
    public async Task Dispose_gives_up_when_the_output_never_returns()
    {
        var output = new BlockingWriter();
        var queue = new LogQueue(output, new FixedClock(), TimeSpan.FromMilliseconds(50));

        queue.Enqueue(Line("first"));
        output.WaitForWrite();
        queue.Enqueue(Line("second"));
        var started = Stopwatch.GetTimestamp();
        queue.Dispose();

        await Assert.That(Stopwatch.GetElapsedTime(started)).IsLessThan(LongLimit);
        await Assert.That(output.Text).IsEqualTo("");

        // Ends the thread.
        output.Continue();
    }

    [Test]
    public async Task Lines_after_Dispose_are_ignored()
    {
        var output = new StringWriter();
        var queue = new LogQueue(output, new FixedClock(), LongLimit);

        queue.Dispose();
        queue.Enqueue(Line("late"));

        await Assert.That(output.ToString()).IsEqualTo("");
    }

    private static StringBuilder Line(string text) => new(text + "\n");

    /// <summary>Blocks every write until <see cref="Continue"/>.</summary>
    private sealed class BlockingWriter : TextWriter
    {
        private readonly ManualResetEventSlim _entered = new();
        private readonly ManualResetEventSlim _continue = new();
        private readonly StringBuilder _text = new();
        private int _writes;

        /// <summary>The number of writes that throw before one succeeds.</summary>
        public int Failures { get; set; }

        /// <summary>The number of writes, with those that failed.</summary>
        public int Writes => Volatile.Read(ref _writes);

        public override Encoding Encoding => Encoding.UTF8;

        public string Text
        {
            get
            {
                lock (_text)
                {
                    return _text.ToString();
                }
            }
        }

        public void WaitForWrite()
        {
            if (!_entered.Wait(LongLimit))
            {
                throw new TimeoutException("The queue did not write.");
            }
        }

        public void WaitForText(string text)
        {
            if (!SpinWait.SpinUntil(() => Text.Contains(text, StringComparison.Ordinal), LongLimit))
            {
                throw new TimeoutException($"The queue did not write: {text}");
            }
        }

        public void Continue() => _continue.Set();

        public override void Write(char[] buffer, int index, int count)
        {
            Interlocked.Increment(ref _writes);
            _entered.Set();
            _continue.Wait();

            if (Failures > 0)
            {
                Failures--;
                throw new IOException("The output failed.");
            }

            lock (_text)
            {
                _text.Append(buffer, index, count);
            }
        }
    }
}
