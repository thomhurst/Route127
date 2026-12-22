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

    private readonly TextWriter _output;
    private readonly TimeProvider _timeProvider;
    private readonly int _capacity;
    private readonly TimeSpan _flushLimit;
    private readonly Thread _thread;

    // Guards the fields below. It is held only to copy a line or to swap the buffers, never while writing.
    private readonly object _gate = new();
    private StringBuilder _waiting = new();
    private int _waitingLines;
    private long _dropped;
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
        _thread = new Thread(WriteLines) { IsBackground = true, Name = "Route127 log" };
        _thread.Start();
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

            // After the first dropped line, shorter ones are dropped too, so that the count is written where lines are missing.
            if (_dropped > 0 || _waiting.Length + line.Length > _capacity)
            {
                _dropped++;
                return;
            }

            _waiting.Append(line);
            _waitingLines++;

            if (_waitingLines == 1)
            {
                Monitor.Pulse(_gate);
            }
        }
    }

    /// <summary>Writes the waiting lines, but gives up at the time limit.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            _closed = true;
            Monitor.Pulse(_gate);
        }

        _thread.Join(_flushLimit);
    }

    private void WriteLines()
    {
        var writing = new StringBuilder();
        long missing = 0;

        while (true)
        {
            int lines;

            lock (_gate)
            {
                while (_waitingLines == 0)
                {
                    if (_closed)
                    {
                        return;
                    }

                    Monitor.Wait(_gate);
                }

                (writing, _waiting) = (_waiting, writing);
                lines = _waitingLines;
                missing += _dropped;
                _waitingLines = 0;
                _dropped = 0;
            }

            if (!TryWrite(writing))
            {
                missing += lines;
            }

            if (missing > 0)
            {
                writing.Clear();
                AppendDropped(writing, missing);

                if (TryWrite(writing))
                {
                    missing = 0;
                }
            }

            // Gives back the memory of a burst.
            writing = writing.Capacity > LogLine.MaxLength ? new StringBuilder() : writing.Clear();
        }
    }

    private void AppendDropped(StringBuilder line, long count)
    {
        KeyValuePair<string, object?>[] values = [new("Count", count)];
        LogLine.Append(line, _timeProvider.GetUtcNow(), LogLevel.Warning, typeof(LogQueue).FullName!, values, null,
            static (values, _) => $"Dropped {values[0].Value} log lines, because the output was too slow or failed.");
    }

    private bool TryWrite(StringBuilder lines)
    {
        try
        {
            _output.Write(lines);
            _output.Flush();
            return true;
        }
        catch (Exception)
        {
            // For example a full disk behind the output. An exception on this thread would end the process.
            return false;
        }
    }
}
