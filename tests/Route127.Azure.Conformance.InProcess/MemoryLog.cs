using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Conformance.Harness;

/// <summary>Keeps the debug log of the server, with lines like those of the container.</summary>
internal sealed class MemoryLog : ILoggerFactory
{
    private readonly ConcurrentQueue<(DateTimeOffset Time, string Text)> _lines = new();

    /// <summary>Returns the lines since a moment.</summary>
    public string ReadSince(DateTimeOffset since) =>
        // Threads can add their lines in another order than that of the times, so this looks at every line.
        string.Join('\n', _lines.Where(line => line.Time >= since).Select(line => line.Text));

    public ILogger CreateLogger(string categoryName) => new Logger(categoryName, _lines);

    public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

    public void Dispose()
    {
    }

    private sealed class Logger(string category, ConcurrentQueue<(DateTimeOffset Time, string Text)> lines) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel is >= LogLevel.Debug and < LogLevel.None;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
            {
                return;
            }

            var time = DateTimeOffset.UtcNow;
            var text = string.Create(
                CultureInfo.InvariantCulture, $"{time:yyyy-MM-ddTHH:mm:ss.fffZ} {logLevel} {category}: {formatter(state, exception)}");
            lines.Enqueue((time, exception is null ? text : $"{text}\n{exception}"));
        }
    }
}
