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
    public async Task A_failed_write_counts_as_dropped_lines_and_does_not_stop_the_queue()
    {
        var output = new BlockingWriter { Failures = 2 };
        var queue = new LogQueue(output, new FixedClock(), LongLimit);

        queue.Enqueue(Line("lost"));
        output.WaitForWrite();
        queue.Enqueue(Line("second"));
        output.Continue();
        queue.Dispose();

        await Assert.That(output.Text).StartsWith("second\n").And.EndsWith("Count=1\n");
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

        /// <summary>The number of writes that throw before one succeeds.</summary>
        public int Failures { get; set; }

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

        public override void Write(StringBuilder? value)
        {
            _entered.Set();
            _continue.Wait();

            if (Failures > 0)
            {
                Failures--;
                throw new IOException("The output failed.");
            }

            lock (_text)
            {
                _text.Append(value);
            }
        }
    }
}
