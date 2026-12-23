using Microsoft.Extensions.Logging;
using Route127.Azure.Server.Logging;
using Route127.Tests.Shared;

namespace Route127.Azure.Server.Tests.Logging;

public partial class ConsoleLogTests
{
    private const string Category = "Route127.Test";

    [Test]
    public async Task Writes_the_time_level_category_message_and_named_values()
    {
        var output = Write(LogLevel.Information, logger => LogOpened(logger, 7, "client one", null));

        await Assert.That(output).IsEqualTo(
            $"{FixedClock.Text} Information {Category}: Connection 7 from client one has (null). Id=7 Client=\"client one\" Extra=null\n");
    }

    [Test]
    [Arguments("", "\"\"")]
    [Arguments("null", "\"null\"")]
    [Arguments("plain", "plain")]
    [Arguments("a=b", "\"a=b\"")]
    [Arguments("a\"b", "\"a\\\"b\"")]
    [Arguments("a\\nb", "\"a\\\\nb\"")]
    [Arguments("a\r\n\tb", "a\\r\\n\\tb")]
    [Arguments("a\u001b[31mb", "a\\u001B[31mb")]
    [Arguments("a\u009b\u0085\u007f\0b", "a\\u009B\\u0085\\u007F\\u0000b")]
    [Arguments("a\u2028\u2029b", "a\\u2028\\u2029b")]
    [Arguments("a\u202eb", "a\\u202Eb")]
    [Arguments("caf\u00e9 \U0001F68C", "\"caf\u00e9 \U0001F68C\"")]
    public async Task Values_cannot_end_the_line_or_control_a_terminal(string value, string expected)
    {
        var output = Write(LogLevel.Information, logger => LogValue(logger, value));

        await Assert.That(output).EndsWith($" Value={expected}\n");
        await Assert.That(output.Count(char.IsControl)).IsEqualTo(1);
    }

    [Test]
    public async Task The_message_cannot_end_the_line_or_control_a_terminal()
    {
        var output = Write(LogLevel.Information, logger => LogValue(logger, "a\r\nb\u001b[0m"));

        await Assert.That(output).IsEqualTo(
            $"{FixedClock.Text} Information {Category}: Got a\\r\\nb\\u001B[0m. Value=a\\r\\nb\\u001B[0m\n");
    }

    [Test]
    public async Task An_exception_goes_on_the_same_line()
    {
        var exception = new InvalidOperationException("first\nsecond");

        var output = Write(LogLevel.Information, logger => LogFailed(logger, exception));

        await Assert.That(output).IsEqualTo(
            $"{FixedClock.Text} Error {Category}: It failed. Exception=\"System.InvalidOperationException: first\\nsecond\"\n");
    }

    [Test]
    public async Task Scopes_are_not_in_the_output()
    {
        var output = Write(LogLevel.Information, logger =>
        {
            using (logger.BeginScope("RequestId:{RequestId}", "abc"))
            {
                LogValue(logger, "x");
            }
        });

        await Assert.That(output).IsEqualTo($"{FixedClock.Text} Information {Category}: Got x. Value=x\n");
    }

    [Test]
    public async Task A_long_line_is_cut()
    {
        var output = Write(LogLevel.Information, logger => LogValue(logger, new string('\n', 1_000_000)));

        await Assert.That(output.Length).IsEqualTo(LogLine.MaxLength + 1);
        await Assert.That(output).EndsWith("...(cut)\n");
    }

    [Test]
    [Arguments(LogLevel.Trace, LogLevel.Trace, LogLevel.Trace)]
    [Arguments(LogLevel.Debug, LogLevel.Debug, LogLevel.Debug)]
    [Arguments(LogLevel.Information, LogLevel.Information, LogLevel.Warning)]
    [Arguments(LogLevel.Warning, LogLevel.Warning, LogLevel.Warning)]
    [Arguments(LogLevel.Error, LogLevel.Error, LogLevel.Error)]
    [Arguments(LogLevel.None, LogLevel.None, LogLevel.None)]
    public async Task Each_level_applies_to_Route127_and_ASP_NET_Core(LogLevel setting, LogLevel route127, LogLevel framework)
    {
        using var output = new LogOutput(TextWriter.Null, new FixedClock(), TimeSpan.FromSeconds(30));
        using var factory = ConsoleLog.CreateFactory(output, new FixedClock(), setting);

        await Assert.That(LowestLevel(factory.CreateLogger("Route127.Azure.EmulatorServer"))).IsEqualTo(route127);
        await Assert.That(LowestLevel(factory.CreateLogger("Microsoft.AspNetCore.Server.Kestrel"))).IsEqualTo(framework);
        await Assert.That(LowestLevel(factory.CreateLogger("Microsoft.Extensions.Hosting.Internal.Host"))).IsEqualTo(LogLevel.None);
    }

    [Test]
    public async Task A_disabled_event_does_not_allocate()
    {
        using var output = new LogOutput(TextWriter.Null, new FixedClock(), TimeSpan.FromSeconds(30));
        using var factory = ConsoleLog.CreateFactory(output, new FixedClock(), LogLevel.Warning);
        var logger = factory.CreateLogger(Category);

        await Assert.That(Allocations.Measure(() => LogOpened(logger, 7, "client", null))).IsEqualTo(0);
    }

    private static LogLevel LowestLevel(ILogger logger)
    {
        var level = LogLevel.Trace;
        while (level < LogLevel.None && !logger.IsEnabled(level))
        {
            level++;
        }

        return level;
    }

    /// <summary>Returns the output after the queue has written everything.</summary>
    private static string Write(LogLevel level, Action<ILogger> log)
    {
        var console = new StringWriter();

        using (var output = new LogOutput(console, new FixedClock(), TimeSpan.FromSeconds(30)))
        using (var factory = ConsoleLog.CreateFactory(output, new FixedClock(), level))
        {
            log(factory.CreateLogger(Category));
        }

        return console.ToString();
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Information, Message = "Connection {Id} from {Client} has {Extra}.")]
    private static partial void LogOpened(ILogger logger, int id, string client, string? extra);

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "Got {Value}.")]
    private static partial void LogValue(ILogger logger, string value);

    [LoggerMessage(EventId = 3, Level = LogLevel.Error, Message = "It failed.")]
    private static partial void LogFailed(ILogger logger, Exception exception);
}
