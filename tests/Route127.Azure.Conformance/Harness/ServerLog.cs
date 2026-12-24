using System.Globalization;
using System.Text.RegularExpressions;

namespace Route127.Azure.Conformance.Harness;

/// <param name="Id">The id in the log.</param>
/// <param name="IdleTimeout">What the client announced, in milliseconds. Null before it has opened the connection.</param>
/// <param name="IsHeld">Whether the server still holds it.</param>
/// <param name="WasSilent">
/// Whether the server gave the connection up because nothing arrived for twice its idle timeout, which is four minutes. A wait can
/// be longer than that, so a test that expects the server to notice the end of a connection has to check this too.
/// </param>
internal sealed record LoggedConnection(string Id, long? IdleTimeout, bool IsHeld, bool WasSilent = false);

/// <summary>
/// Finds the AMQP connections of the server in its debug log. The gauge from https://github.com/thomhurst/Route127/issues/52
/// can replace this.
/// </summary>
internal static partial class ServerLog
{
    /// <summary>Returns every connection that started in this part of the log.</summary>
    public static IReadOnlyList<LoggedConnection> ReadConnections(string log)
    {
        var idleTimeouts = Opened.Matches(log).ToDictionary(
            match => match.Groups["id"].Value, match => long.Parse(match.Groups["idle"].Value, CultureInfo.InvariantCulture));
        var ended = Ended.Matches(log).Select(match => match.Groups["id"].Value).ToHashSet();
        var silent = Silent.Matches(log).Select(match => match.Groups["id"].Value).ToHashSet();
        return
        [
            .. Started.Matches(log)
                .Select(match => match.Groups["id"].Value)
                .Select(id => new LoggedConnection(id, idleTimeouts.TryGetValue(id, out var idle) ? idle : null, !ended.Contains(id), silent.Contains(id))),
        ];
    }

    // The messages are in src/Route127.Amqp.Server/AmqpConnection.cs.
    [GeneratedRegex(@": Connection (?<id>\S+) started from ")]
    private static partial Regex Started { get; }

    [GeneratedRegex(@": Connection (?<id>\S+) opened\. Client: .*?idle-time-out (?<idle>\d+)\.")]
    private static partial Regex Opened { get; }

    [GeneratedRegex(@": Connection (?<id>\S+) closed with \S+: The client was silent for too long\.")]
    private static partial Regex Silent { get; }

    [GeneratedRegex(@": Connection (?<id>\S+) ended\.")]
    private static partial Regex Ended { get; }
}
