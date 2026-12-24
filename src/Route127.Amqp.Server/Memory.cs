namespace Route127.Amqp.Server;

/// <summary>A limit on what the engine keeps for clients.</summary>
public enum MemoryLimit : byte
{
    /// <summary>The <see cref="IMemoryBudget"/>, which all connections of a server share.</summary>
    Budget,

    /// <summary>The limit of one connection, or that of all partly received messages together.</summary>
    Connection,

    /// <summary>The whole <see cref="IMemoryBudget"/>. The message can never fit, whatever else is in use.</summary>
    WholeBudget,
}

/// <summary>
/// Counts what the engine keeps for clients, together with what the rest of the server keeps. Implemented by the protocol layer
/// and called by the engine.
/// </summary>
/// <remarks>
/// Every member is thread-safe and non-blocking, and takes no lock. The engine releases exactly what it has reserved or added,
/// at the latest when the connection ends.
/// </remarks>
public interface IMemoryBudget
{
    /// <summary>The size of the budget in bytes, or <see cref="long.MaxValue"/> for none. The limits of a connection depend on it.</summary>
    long LimitInBytes { get; }

    /// <summary>Reserves bytes that are about to be kept, or returns false and changes nothing.</summary>
    bool TryReserve(long bytes);

    /// <summary>
    /// Reserves bytes for the rest of a message that has started to arrive, or returns false and changes nothing. Unlike
    /// <see cref="TryReserve"/>, it succeeds whenever there is room, also right after another operation was refused.
    /// </summary>
    bool TryReserveMore(long bytes);

    /// <summary>Counts bytes that must be kept also when the budget is used.</summary>
    void Add(long bytes);

    /// <summary>Gives back bytes that were reserved or added.</summary>
    void Release(long bytes);

    /// <summary>
    /// Notes that an operation is refused and returns the error for the client. Called once for each refused operation, and not
    /// for a failed reservation whose operation ends in another way.
    /// </summary>
    /// <param name="limit">The limit that the operation would have passed.</param>
    AmqpErrorInfo Refuse(MemoryLimit limit);
}
