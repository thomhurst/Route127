using System.Buffers;
using System.IO.Pipelines;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server.Links;
using Route127.Logging;

namespace Route127.Amqp.Server;

/// <summary>What the server tells clients about itself in its open frame.</summary>
/// <param name="Product">The name of the product.</param>
/// <param name="Version">The version of the product.</param>
public sealed record AmqpServerIdentity(string Product, string Version);

/// <summary>The AMQP engine. One instance runs all connections of one server.</summary>
/// <remarks>
/// It accepts every client, whatever its credentials. The resolver decides which links it can open.
/// </remarks>
public sealed class AmqpConnectionHost : IAmqpConnectionHost
{
    // The open frame must fit into 512 bytes, because the client has not announced its maximum frame size yet.
    private const int MaxPropertiesLength = 256;

    // Several, so that a second problem is visible soon after the first. Our own choice.
    private const int WarningsPerMinute = 10;

    private readonly TimeProvider _connectionClock;
    private readonly ILogger _logger;
    private readonly IMemoryBudget _memory;
    private readonly Func<AmqpSession, ISessionHandler> _createHandler;
    private readonly byte[] _containerId;
    private readonly byte[] _openProperties;
    private int _incomingLinks;
    private int _outgoingLinks;
    private int _sessions;

    /// <summary>Creates the engine.</summary>
    /// <param name="identity">The name and version that clients see.</param>
    /// <param name="resolver">Finds the endpoint of each link.</param>
    /// <param name="memory">Counts what the engine keeps for clients.</param>
    /// <param name="connectionClock">The clock for idle timeouts, heartbeats and time limits. Never the broker clock.</param>
    /// <param name="logger">Receives state changes at debug level, protocol errors as warnings, and frames at trace level without their content.</param>
    public AmqpConnectionHost(
        AmqpServerIdentity identity,
        ILinkEndpointResolver resolver,
        IMemoryBudget memory,
        TimeProvider connectionClock,
        ILogger<AmqpConnectionHost> logger)
        : this(identity, memory, connectionClock, logger, session => new LinkRegistry(session, resolver))
    {
        ArgumentNullException.ThrowIfNull(resolver);
    }

    internal AmqpConnectionHost(
        AmqpServerIdentity identity,
        IMemoryBudget memory,
        TimeProvider connectionClock,
        ILogger logger,
        Func<AmqpSession, ISessionHandler> createHandler)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(memory);
        ArgumentNullException.ThrowIfNull(connectionClock);
        ArgumentNullException.ThrowIfNull(logger);

        _memory = memory;
        SharedMemory = new SharedConnectionMemory(memory);
        _connectionClock = connectionClock;
        _logger = logger;
        _createHandler = createHandler;

        Span<byte> containerId = stackalloc byte[32];
        Guid.NewGuid().TryFormat(containerId, out _, "N");
        _containerId = containerId.ToArray();
        _openProperties = EncodeProperties(identity);
    }

    /// <inheritdoc/>
    public Task RunAsync(IDuplexPipe transport, ConnectionInfo info, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(info);

        return new AmqpConnection(this, transport, info).RunAsync(ct);
    }

    /// <summary>Returns the number of open links of all connections in one direction. Any thread can call it.</summary>
    public int GetLinkCount(LinkDirection direction) => Volatile.Read(ref GetLinks(direction));

    /// <summary>The number of open AMQP sessions of all connections. Any thread can read it.</summary>
    public int SessionCount => Volatile.Read(ref _sessions);

    internal void OnSessionBegun() => Interlocked.Increment(ref _sessions);

    internal void OnSessionEnded() => Interlocked.Decrement(ref _sessions);

    internal void OnLinkOpened(LinkDirection direction) => Interlocked.Increment(ref GetLinks(direction));

    internal void OnLinkEnded(LinkDirection direction) => Interlocked.Decrement(ref GetLinks(direction));

    private ref int GetLinks(LinkDirection direction) =>
        ref direction == LinkDirection.Incoming ? ref _incomingLinks : ref _outgoingLinks;

    internal TimeProvider ConnectionClock => _connectionClock;

    internal ILogger Logger => _logger;

    /// <summary>Limits the warnings about protocol errors of all connections together.</summary>
    internal LogLimit ProtocolWarnings { get; } = new(WarningsPerMinute);

    /// <summary>Limits the warnings about refused deliveries of all connections together.</summary>
    internal LogLimit DeliveryWarnings { get; } = new(WarningsPerMinute);

    internal IMemoryBudget Memory => _memory;

    /// <summary>Limits what all connections together make the engine keep.</summary>
    internal SharedConnectionMemory SharedMemory { get; }

    internal ReadOnlySpan<byte> ContainerId => _containerId;

    /// <summary>The encoded map of properties for the open frame.</summary>
    internal ReadOnlySpan<byte> OpenProperties => _openProperties;

    /// <summary>
    /// Rents the array for a frame that is not in one piece. The caller returns it to the shared pool. A property only so that tests
    /// can make it fail.
    /// </summary>
    internal Func<int, byte[]> RentFrame { get; set; } = static size => ArrayPool<byte>.Shared.Rent(size);

    /// <summary>
    /// Wakes the read loop of a connection on another thread, or returns false. Null for the thread pool. A property only so that
    /// tests can make it fail. The transport has its own queue, and this one is used when that has failed.
    /// </summary>
    internal Func<IThreadPoolWorkItem, bool>? WakeQueue { get; init; }

    /// <summary>The same as <see cref="WakeQueue"/>, for the writer of a connection.</summary>
    internal Func<IThreadPoolWorkItem, bool>? WriterQueue { get; init; }

    internal ISessionHandler CreateHandler(AmqpSession session) => _createHandler(session);

    private static byte[] EncodeProperties(AmqpServerIdentity identity)
    {
        var buffer = new FrameBuffer();
        var writer = new AmqpWriter(buffer);
        try
        {
            var map = writer.BeginMap();
            writer.WriteSymbol("product"u8);
            writer.WriteString(identity.Product);
            writer.WriteSymbol("version"u8);
            writer.WriteString(identity.Version);
            writer.EndMap(map, 2);
            writer.Flush();
        }
        finally
        {
            writer.Dispose();
        }

        return buffer.Length <= MaxPropertiesLength
            ? buffer.Take().ToArray()
            : throw new ArgumentException("The product and version are too long.", nameof(identity));
    }
}
