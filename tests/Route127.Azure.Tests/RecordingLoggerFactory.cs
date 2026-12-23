using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Tests;

/// <summary>Keeps every event of every level as text.</summary>
internal sealed class RecordingLoggerFactory : ILoggerFactory
{
    /// <summary>The level, category and message of each event, and its exception if it has one.</summary>
    public ConcurrentQueue<string> Entries { get; } = new();

    /// <summary>The start of the categories whose loggers throw at every event, like a broken logger of a host application.</summary>
    public string? BrokenCategory { get; set; }

    public bool IsDisposed { get; private set; }

    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

    public void AddProvider(ILoggerProvider provider)
    {
    }

    public void Dispose() => IsDisposed = true;

    private sealed class Logger(RecordingLoggerFactory factory, string category) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (factory.BrokenCategory is { } broken && category.StartsWith(broken, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("broken logger");
            }

            var text = $"{logLevel} {category} {formatter(state, exception)}";
            factory.Entries.Enqueue(exception is null ? text : $"{text} {exception}");
        }
    }
}
