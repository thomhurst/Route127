using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Server.Logging;

/// <summary>Writes each event as one line to a <see cref="LogOutput"/>, which the caller owns.</summary>
internal sealed class ConsoleLog(LogOutput output, TimeProvider timeProvider) : ILoggerProvider
{
    // The most characters that each thread keeps between events. Most lines are much shorter.
    private const int KeptCapacity = 4 * 1024;

    [ThreadStatic]
    private static StringBuilder? s_line;

    /// <summary>Creates the factory for the server. <paramref name="level"/> is the lowest level that Route127 logs.</summary>
    public static LoggerFactory CreateFactory(LogOutput output, TimeProvider timeProvider, LogLevel level)
    {
        // ASP.NET Core logs each request at Information, which is only useful when looking for a problem.
        var frameworkLevel = level is LogLevel.Information ? LogLevel.Warning : level;

        var filters = new LoggerFilterOptions { MinLevel = level };
        filters.Rules.Add(new LoggerFilterRule(null, "Microsoft", frameworkLevel, null));
        // The host logs a failed start with a stack trace and then throws. Program prints that failure as one line.
        filters.Rules.Add(new LoggerFilterRule(null, "Microsoft.Extensions.Hosting", LogLevel.None, null));

        return new LoggerFactory([new ConsoleLog(output, timeProvider)], filters);
    }

    public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

    public void Dispose()
    {
    }

    private void Write<TState>(LogLevel level, string category, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        // Taken while in use, because formatting a value can log another event.
        var line = s_line ?? new StringBuilder();
        s_line = null;

        LogLine.Append(line, timeProvider.GetUtcNow(), level, category, state, exception, formatter);
        output.Enqueue(line);

        s_line = line.Capacity <= KeptCapacity ? line.Clear() : null;
    }

    private sealed class Logger(ConsoleLog log, string category) : ILogger
    {
        // The factory applies the filters before it calls this.
        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        // Scopes are not in the output, as the README says. The values of an event are.
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
            {
                log.Write(logLevel, category, state, exception, formatter);
            }
        }
    }
}
