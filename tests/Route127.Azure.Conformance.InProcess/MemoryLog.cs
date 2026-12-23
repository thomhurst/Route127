using System.Globalization;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Keeps the newest lines of the debug log of the server, like those of the container. The capacity must hold the log of the
/// longest test, and other tests run at the same time as that one. A whole run writes about 24,000 lines.
/// </summary>
internal sealed class MemoryLog(int capacity = 100_000, TimeProvider? clock = null) : ILoggerFactory
{
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private readonly Queue<(DateTimeOffset Time, string Text)> _lines = new();
    private readonly Lock _lock = new();
    private DateTimeOffset? _lastDropped;

    /// <summary>Returns the lines since a moment that are still here.</summary>
    /// <param name="since">The moment.</param>
    /// <param name="isComplete">False when the log has dropped lines from that time.</param>
    public string ReadSince(DateTimeOffset since, out bool isComplete)
    {
        (DateTimeOffset Time, string Text)[] lines;
        lock (_lock)
        {
            isComplete = _lastDropped is not { } dropped || dropped < since;
            lines = [.. _lines];
        }

        // Threads can add their lines in another order than that of the times, so this looks at every line.
        return string.Join('\n', lines.Where(line => line.Time >= since).Select(line => line.Text));
    }

    public ILogger CreateLogger(string categoryName) => new Logger(categoryName, this);

    public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

    public void Dispose()
    {
    }

    private void Add(DateTimeOffset time, string text)
    {
        lock (_lock)
        {
            if (_lines.Count == capacity)
            {
                var dropped = _lines.Dequeue().Time;
                _lastDropped = _lastDropped > dropped ? _lastDropped : dropped;
            }

            _lines.Enqueue((time, text));
        }
    }

    private sealed class Logger(string category, MemoryLog log) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel is >= LogLevel.Debug and < LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
            {
                return;
            }

            var time = log._clock.GetUtcNow();
            var text = string.Create(
                CultureInfo.InvariantCulture, $"{time:yyyy-MM-ddTHH:mm:ss.fffZ} {logLevel} {category}: {formatter(state, exception)}");
            log.Add(time, exception is null ? text : $"{text}\n{exception}");
        }
    }
}
