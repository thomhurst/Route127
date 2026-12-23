namespace Route127.Bench.Footprint;

/// <summary>What one footprint run measures. The defaults are the reference settings.</summary>
internal sealed record FootprintOptions
{
    public const int MinimumProcessRuns = 30;
    public const int MinimumContainerRuns = 12;

    public int ProcessRuns { get; init; } = MinimumProcessRuns;

    public int ContainerRuns { get; init; } = MinimumContainerRuns;

    /// <summary>How many servers to start for the idle memory. Now and then one needs 8% more than the others.</summary>
    public int IdleRuns { get; init; } = 5;

    public int Connections { get; init; } = 1_000;

    public int Messages { get; init; } = 100_000;

    /// <summary>How many of the messages stay in the queue. Only the pause measurement uses it.</summary>
    public int KeptMessages { get; init; }

    public int MessageBytes { get; init; } = 1_024;

    public string Queue { get; init; } = "bench-queue";

    /// <summary>Whether TLS is on in the server, and the connections use it.</summary>
    public bool Tls { get; init; }

    /// <summary>How long the server is left alone before each reading.</summary>
    public TimeSpan Settle { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long the server is left alone after the last message is settled.</summary>
    public TimeSpan DrainSettle { get; init; } = TimeSpan.FromSeconds(30);
}
