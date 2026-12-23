namespace Route127.Bench.Load.Mixed;

/// <summary>One reading of the gauges in <c>docs/metrics.md</c>.</summary>
internal sealed record ServerGauges(long Connections, long AmqpSessions, long Links, long Messages, long CountedBytes)
{
    public const string MeterName = "Route127.Azure";

    /// <summary>The gauges that are read. The counters are left out, because listening to them costs time for each message.</summary>
    public static readonly IReadOnlyList<string> Instruments =
    [
        "route127.connections.active", "route127.amqp_sessions.active", "route127.links.active", "route127.entity.messages", "route127.memory.used",
    ];

    /// <summary>Adds up the values of each gauge over its tags.</summary>
    /// <exception cref="InvalidDataException">A gauge is missing, so the server is older than this tool.</exception>
    public static ServerGauges Create(IReadOnlyDictionary<string, long> totals)
    {
        return new ServerGauges(Read(0), Read(1), Read(2), Read(3), Read(4));

        long Read(int index) => totals.TryGetValue(Instruments[index], out var value)
            ? value
            : throw new InvalidDataException($"The server has no gauge {Instruments[index]}.");
    }

    public override string ToString() => FormattableString.Invariant(
        $"{Connections} connections, {AmqpSessions} AMQP sessions, {Links} links, {Messages} messages and {CountedBytes} counted bytes");
}

internal interface IServerGaugeReader : IAsyncDisposable
{
    /// <summary>Returns values that the server measured after this call.</summary>
    Task<ServerGauges> ReadAsync(CancellationToken cancellationToken);
}
