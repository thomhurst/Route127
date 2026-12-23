using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Server.Logging;

/// <summary>
/// Holds log lines until its own thread has written them, so that a blocked output never blocks a caller. When the queue
/// is full it drops lines, and writes how many once the output continues.
/// </summary>
internal sealed class LogQueue : IDisposable
{
    /// <summary>The most characters that wait. The thread can hold as many again while it writes them.</summary>
    public const int DefaultCapacity = 512 * 1024;

    private const int SmallestBuffer = 4 * 1024;

    private readonly TextWriter _output;
    private readonly TimeProvider _timeProvider;
    private readonly int _capacity;
    private readonly TimeSpan _flushLimit;
    private readonly Thread _thread;

    // Guards the fields below. It is held only to copy a line or to swap the buffers, never while writing. The thread and
    // the callers of Flush wait on it for different conditions, so every change wakes all of them.
    private readonly object _gate = new();
    // Kept between writes, so that steady logging does not allocate.
    private char[] _waiting = [];
    private char[] _writing = [];
    private int _waitingLength;
    private int _waitingLines;
    private long _accepted;
    private long _handled;
    private Gap _dropped;
    private bool _closed;

    /// <param name="output">Receives whole lines in each write.</param>
    /// <param name="timeProvider">The clock for the line about dropped lines.</param>
    /// <param name="flushLimit">How long <see cref="Dispose"/> waits for the output.</param>
    /// <param name="capacity">The most characters that wait. At least one line of the longest length must fit.</param>
    public LogQueue(TextWriter output, TimeProvider timeProvider, TimeSpan flushLimit, int capacity = DefaultCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(capacity, LogLine.MaxLength);

        _output = output;
        _timeProvider = timeProvider;
        _capacity = capacity;
        _flushLimit = flushLimit;
        // A background thread, so that the process can end while the output is blocked.
        // It reads the settings below only after the first line or Dispose, so an initializer can still set them.
        _thread = new Thread(WriteLines) { IsBackground = true, Name = "Route127 log" };
        _thread.Start();
    }

    /// <summary>How long the thread waits after a failed write, so that a broken output costs little.</summary>
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// How long nothing is logged before the queue gives back the memory of its buffers. While the output fails,
    /// <see cref="RetryDelay"/> applies instead.
    /// </summary>
    public TimeSpan IdleLimit { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Whether the thread disposes the output after its last write, also when that is after the time limit of
    /// <see cref="Dispose"/>.
    /// </summary>
    public bool OwnsOutput { get; init; }

    /// <summary>The characters that both buffers have room for.</summary>
    public int BufferSize
    {
        get
        {
            lock (_gate)
            {
                return _waiting.Length + _writing.Length;
            }
        }
    }

    /// <summary>Copies one line, with its line break, or drops it. Never waits for the output.</summary>
    public void Enqueue(StringBuilder line)
    {
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }

            var length = _waitingLength + line.Length;

            // After the first dropped line, shorter ones are dropped too, so that the count is written where lines are missing.
            if (_dropped.Lines > 0 || length > _capacity)
            {
                _dropped = _dropped.Lines > 0 ? _dropped.Add(1) : new Gap(1, _timeProvider.GetUtcNow());
                return;
            }

            if (length > _waiting.Length)
            {
                var size = Math.Max(length, Math.Max(SmallestBuffer, _waiting.Length * 2));
                Array.Resize(ref _waiting, Math.Min(size, _capacity));
            }

            line.CopyTo(0, _waiting, _waitingLength, line.Length);
            _waitingLength = length;
            _waitingLines++;
            _accepted++;

            if (_waitingLines == 1)
            {
                Monitor.PulseAll(_gate);
            }
        }
    }

    /// <summary>
    /// Waits until the output has the lines that were accepted before this call. Returns <see langword="false"/> at the
    /// time limit.
    /// </summary>
    public bool Flush(TimeSpan limit)
    {
        var started = Stopwatch.GetTimestamp();

        lock (_gate)
        {
            var target = _accepted;

            while (_handled < target)
            {
                var remaining = limit - Stopwatch.GetElapsedTime(started);

                if (remaining <= TimeSpan.Zero)
                {
                    return false;
                }

                Monitor.Wait(_gate, remaining);
            }

            return true;
        }
    }

    /// <summary>Writes the waiting lines, but gives up at the time limit.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            _closed = true;
            Monitor.PulseAll(_gate);
        }

        _thread.Join(_flushLimit);
    }

    private void WriteLines()
    {
        // The lines that a failed write lost, until the output has their number.
        var lost = default(Gap);
        var last = false;

        while (!last)
        {
            char[] writing;
            int length;
            int lines;
            Gap dropped;

            lock (_gate)
            {
                if (lost.Lines > 0)
                {
                    // Does not wait for lines, because the output can work again while nothing is logged.
                    WaitToRetry();
                }
                else
                {
                    WaitForLines();
                }

                // A closed queue accepts nothing more, so this turn has everything that is left.
                last = _closed;
                (_writing, _waiting) = (_waiting, _writing);
                (writing, length, lines, dropped) = (_writing, _waitingLength, _waitingLines, _dropped);
                (_waitingLength, _waitingLines, _dropped) = (0, 0, default);
            }

            // The failed write can have ended inside a line, so the report starts on a new one.
            if (lost.Lines > 0 && TryWriteReport(lost, "\n"))
            {
                lost = default;
            }

            if (lost.Lines > 0)
            {
                // The output still fails, so another write would only cost time.
                lost = lost.Add(lines + dropped.Lines);
            }
            else if (length > 0 && !TryWrite(writing, length))
            {
                lost = new Gap(lines + dropped.Lines, _timeProvider.GetUtcNow());
            }
            else if (dropped.Lines > 0 && !TryWriteReport(dropped, ""))
            {
                lost = dropped;
            }

            lock (_gate)
            {
                _handled += lines;
                Monitor.PulseAll(_gate);
            }
        }

        if (OwnsOutput)
        {
            _output.Dispose();
        }
    }

    /// <summary>Waits for the retry delay or until the queue closes. The caller holds the lock.</summary>
    private void WaitToRetry()
    {
        var started = Stopwatch.GetTimestamp();

        while (!_closed && RetryDelay - Stopwatch.GetElapsedTime(started) is var remaining && remaining > TimeSpan.Zero)
        {
            Monitor.Wait(_gate, remaining);
        }

        if (_waitingLines == 0)
        {
            ReleaseBuffers();
        }
    }

    /// <summary>Waits until there are lines or the queue closes. The caller holds the lock.</summary>
    private void WaitForLines()
    {
        while (!_closed && _waitingLines == 0)
        {
            var hasBuffers = _waiting.Length + _writing.Length > 0;
            var signalled = Monitor.Wait(_gate, hasBuffers ? IdleLimit : Timeout.InfiniteTimeSpan);

            if (!signalled && _waitingLines == 0)
            {
                ReleaseBuffers();
            }
        }
    }

    /// <summary>Gives back the memory of the buffers while they are empty. The caller holds the lock.</summary>
    private void ReleaseBuffers()
    {
        _waiting = [];
        _writing = [];
    }

    private bool TryWriteReport(Gap gap, string prefix)
    {
        KeyValuePair<string, object?>[] values = [new("Count", gap.Lines)];
        var line = new StringBuilder();
        // The time when the first line went missing, because the output can stay blocked for long after it.
        LogLine.Append(line, gap.Start, LogLevel.Warning, typeof(LogQueue).FullName!, values, null,
            static (values, _) => $"Dropped {values[0].Value} log lines, because the output was too slow or failed.");

        var text = line.Insert(0, prefix).ToString().ToCharArray();
        return TryWrite(text, text.Length);
    }

    private bool TryWrite(char[] text, int length)
    {
        try
        {
            _output.Write(text, 0, length);
            _output.Flush();
            return true;
        }
        catch (Exception)
        {
            // For example a full disk behind the output. An exception on this thread would end the process.
            return false;
        }
    }

    /// <summary>Lines that are missing from the output, and when the first one went missing.</summary>
    private readonly record struct Gap(long Lines, DateTimeOffset Start)
    {
        public Gap Add(long lines) => this with { Lines = Lines + lines };
    }
}
