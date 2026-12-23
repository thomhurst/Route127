using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Keeps the text of every entry from a level upwards.</summary>
internal sealed class ListLogger(LogLevel minimum) : ILogger
{
    public ConcurrentQueue<string> Texts { get; } = new();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => logLevel >= minimum;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
        Texts.Enqueue(formatter(state, exception));
}
