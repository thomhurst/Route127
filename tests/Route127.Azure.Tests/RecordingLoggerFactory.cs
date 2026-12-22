using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Tests;

/// <summary>Keeps every event of every level as text.</summary>
internal sealed class RecordingLoggerFactory : ILoggerFactory
{
    /// <summary>The level, category and message of each event, and its exception if it has one.</summary>
    public ConcurrentQueue<string> Entries { get; } = new();

    public bool IsDisposed { get; private set; }

    public ILogger CreateLogger(string categoryName) => new Logger(categoryName, Entries);

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose() => IsDisposed = true;

    private sealed class Logger(string category, ConcurrentQueue<string> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var text = $"{logLevel} {category} {formatter(state, exception)}";
            entries.Enqueue(exception is null ? text : $"{text} {exception}");
        }
    }
}
