using System.Text;

namespace Route127.Azure.Server.Logging;

/// <summary>
/// Passes each log line to the console, and to a file once there is one. Each has its own queue, so that neither waits for
/// the other.
/// </summary>
/// <param name="console">Receives whole lines in each write.</param>
/// <param name="timeProvider">The clock for the lines about dropped lines.</param>
/// <param name="flushLimit">How long <see cref="Dispose"/> waits for each output.</param>
internal sealed class LogOutput(TextWriter console, TimeProvider timeProvider, TimeSpan flushLimit) : IDisposable
{
    private readonly LogQueue _console = new(console, timeProvider, flushLimit);
    private volatile LogQueue? _file;

    /// <summary>Also writes the lines after this call to <paramref name="file"/>, and takes ownership of it. Call it once.</summary>
    public void AddFile(TextWriter file) => _file = new LogQueue(file, timeProvider, flushLimit) { OwnsOutput = true };

    /// <summary>Copies one line, with its line break. Never waits for an output.</summary>
    public void Enqueue(StringBuilder line)
    {
        _console.Enqueue(line);
        _file?.Enqueue(line);
    }

    /// <summary>
    /// Waits until the console has the lines before this call. Returns <see langword="false"/> at the time limit.
    /// </summary>
    public bool FlushConsole(TimeSpan limit) => _console.Flush(limit);

    /// <summary>Writes the waiting lines, but gives up on an output at its time limit.</summary>
    public void Dispose()
    {
        _console.Dispose();
        _file?.Dispose();
    }
}
