using Microsoft.Extensions.Logging;

namespace Route127.Logging;

/// <summary>
/// Passes events and scopes to the logger of the host application, and drops its exceptions. For code that logs after it has changed
/// something, in a timer or while it stops, where a broken logger must not make the operation fail or end the process.
/// </summary>
/// <remarks>Like <see cref="LogText"/>, this file is compiled into every library that needs it.</remarks>
internal sealed class SafeLogger(ILogger inner) : ILogger
{
    public bool IsEnabled(LogLevel logLevel)
    {
        try
        {
            return inner.IsEnabled(logLevel);
        }
        catch (Exception)
        {
            return false;
        }
    }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull
    {
        try
        {
            return inner.BeginScope(state);
        }
        catch (Exception)
        {
            return null;
        }
    }

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        try
        {
            inner.Log(logLevel, eventId, state, exception, formatter);
        }
        catch (Exception)
        {
            // There is nowhere to report it.
        }
    }
}
