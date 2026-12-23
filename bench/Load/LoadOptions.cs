using System.Globalization;
using System.Text.Json.Serialization;

namespace Route127.Bench.Load;

internal enum LoadMode
{
    /// <summary>Closed loop: a fixed number of operations is always in flight.</summary>
    Throughput,

    /// <summary>Open loop: messages are sent at a fixed rate, whatever the server does.</summary>
    Latency,

    /// <summary>A closed loop that also samples memory.</summary>
    Soak,
}

internal sealed record LoadOptions
{
    public required LoadMode Mode { get; init; }

    public required string Preset { get; init; }

    public required string Entity { get; init; }

    /// <summary>One of <see cref="ClientTypes"/>.</summary>
    public string Client { get; init; } = ClientTypes.Sdk;

    public int MessageBytes { get; init; } = 1_024;

    /// <summary>Ends the measurement after this many messages. Null means that <see cref="Duration"/> ends it.</summary>
    public long? Messages { get; init; }

    public TimeSpan Duration { get; init; } = TimeSpan.FromSeconds(30);

    public TimeSpan WarmUp { get; init; } = TimeSpan.FromSeconds(5);

    public int Clients { get; init; } = 1;

    /// <summary>
    /// The queues that the clients share. With one, all use <see cref="Entity"/>. With more, each client uses one queue, whose
    /// name is <see cref="Entity"/> with a number.
    /// </summary>
    public int Queues { get; init; } = 1;

    /// <summary>Operations in flight for each client.</summary>
    public int InFlight { get; init; } = 16;

    /// <summary>Messages per second over all clients, in latency mode.</summary>
    public double Rate { get; init; } = 1_000;

    /// <summary>
    /// Messages that wait in <see cref="HeldEntity"/> during the whole run, so that the server has a large heap. Nobody
    /// receives them.
    /// </summary>
    public int Held { get; init; }

    /// <summary>Whether the clients use the port with TLS of the server container.</summary>
    public bool Tls { get; init; }

    /// <summary>The CPUs that the server container may use, as <c>docker run --cpuset-cpus</c> takes them. Null means all.</summary>
    public string? ServerCpuSet { get; init; }

    /// <summary>The CPUs that the client container may use. Null means all.</summary>
    public string? ClientCpuSet { get; init; }

    public const string HeldEntity = "bench-held-queue";

    /// <summary>How long the run waits for the remaining messages when none arrive. A pause of the tool itself hardly counts.</summary>
    public TimeSpan DrainLimit { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>How long the receivers keep listening for duplicates after the last message.</summary>
    public TimeSpan QuietPeriod { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>How often the run records its message count and memory. Null means every 10 seconds in soak mode, and never in the others.</summary>
    public TimeSpan? SampleInterval { get; init; }

    /// <summary>Returns the queue or topic of the client with this number.</summary>
    public string EntityOf(int client) => Queues == 1 ? Entity : string.Create(CultureInfo.InvariantCulture, $"{Entity}-{client % Queues}");
}

[JsonSerializable(typeof(LoadOptions))]
internal sealed partial class LoadJson : JsonSerializerContext;
