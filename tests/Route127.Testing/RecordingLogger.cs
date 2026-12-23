using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Route127.Testing;

/// <summary>Keeps every entry of every level, with its values and exception. Also the factory of itself.</summary>
public sealed class RecordingLogger : ILogger, ILoggerFactory
{
    private readonly ConcurrentQueue<(LogLevel Level, string Text)> _entries = new();

    /// <summary>Thrown by every call to <see cref="Log"/>, like a broken logger of a host application.</summary>
    public Exception? Failure { get; set; }

    /// <summary>Runs during every call to <see cref="Log"/>, on the thread that logs.</summary>
    public Action? Logging { get; set; }

    public IReadOnlyList<(LogLevel Level, string Text)> Entries => [.. _entries];

    public string[] GetTexts(LogLevel level) => [.. _entries.Where(entry => entry.Level == level).Select(entry => entry.Text)];

    public void Log<TState>(
        LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        Logging?.Invoke();
        if (Failure is not null)
        {
            throw Failure;
        }

        var values = state is IEnumerable<KeyValuePair<string, object?>> pairs ? string.Join(' ', pairs.Select(pair => pair.Value)) : "";
        _entries.Enqueue((logLevel, $"{formatter(state, exception)} [{values}] {exception}"));
    }

    public bool IsEnabled(LogLevel logLevel) => true;

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public ILogger CreateLogger(string categoryName) => this;

    public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

    public void Dispose()
    {
    }
}
