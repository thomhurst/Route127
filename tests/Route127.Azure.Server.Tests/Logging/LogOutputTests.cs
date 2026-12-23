using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Azure.Server.Logging;
using Route127.Tests.Shared;

namespace Route127.Azure.Server.Tests.Logging;

public class LogOutputTests
{
    private static TimeSpan LongLimit => TestWait.Limit;

    [Test]
    public async Task The_file_gets_the_lines_after_it_is_added_and_the_console_gets_all()
    {
        var console = new StringWriter();
        var file = new StringWriter();

        using (var output = new LogOutput(console, new FixedClock(), LongLimit))
        {
            output.Enqueue(new StringBuilder("first\n"));
            output.AddFile(file);
            output.Enqueue(new StringBuilder("second\n"));
        }

        await Assert.That(console.ToString()).IsEqualTo("first\nsecond\n");
        await Assert.That(file.ToString()).IsEqualTo("second\n");
    }

    [Test]
    public async Task A_blocked_file_does_not_stop_the_console_or_the_caller()
    {
        var console = new StringWriter();
        using var file = new BlockedWriter();
        var output = new LogOutput(console, new FixedClock(), TimeSpan.FromMilliseconds(50));
        output.AddFile(file);
        // More than the queue of the file can hold.
        var line = new StringBuilder(new string('x', LogLine.MaxLength) + "\n");
        var count = (2 * LogQueue.DefaultCapacity / line.Length) + 2;

        for (var i = 0; i < count; i++)
        {
            output.Enqueue(line);
            await Assert.That(output.FlushConsole(LongLimit)).IsTrue();
        }

        output.Dispose();

        await Assert.That(console.ToString().Length).IsEqualTo(count * line.Length);

        // The thread of the file ends, and closes it, after Dispose has given up.
        file.Continue.Set();
        await Assert.That(file.Closed.Wait(LongLimit)).IsTrue();
    }

    [Test]
    public async Task A_directory_that_cannot_be_written_gives_one_warning()
    {
        var parent = Directory.CreateTempSubdirectory("route127-");
        try
        {
            // A file in the place of the directory fails for every user, also for root.
            var path = Path.Combine(parent.FullName, "logs");
            await File.WriteAllTextAsync(path, "");
            var console = new StringWriter();

            using (var output = new LogOutput(console, new FixedClock(), LongLimit))
            using (var factory = ConsoleLog.CreateFactory(output, new FixedClock(), LogLevel.Information))
            {
                ServerCommand.AddLogFile(output, factory.CreateLogger("Test"), path);
                output.Enqueue(new StringBuilder("next\n"));
            }

            await Assert.That(console.ToString())
                .StartsWith($"{FixedClock.Text} Warning Test: The log is only on standard output, because no file can be written in {path}: ")
                .And.EndsWith("\nnext\n");
            await Assert.That(console.ToString().Count(character => character == '\n')).IsEqualTo(2);
        }
        finally
        {
            parent.Delete(recursive: true);
        }
    }

    private sealed class BlockedWriter : TextWriter
    {
        public ManualResetEventSlim Continue { get; } = new();

        public ManualResetEventSlim Closed { get; } = new();

        public override Encoding Encoding => Encoding.UTF8;

        public override void Write(char[] buffer, int index, int count) => Continue.Wait();

        protected override void Dispose(bool disposing)
        {
            Closed.Set();
            base.Dispose(disposing);
        }
    }
}
