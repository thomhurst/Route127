using System.Runtime.CompilerServices;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>
/// The memory of the responses that wait because their client gives no credit or does not read. All nodes of a server share one
/// instance, so that the limit of a connection applies to all of its links together.
/// </summary>
internal sealed class WaitingResponses(MemoryBudget budget)
{
    // Compares by reference. An entry goes away with its connection.
    private readonly ConditionalWeakTable<ConnectionInfo, ConnectionResponses> _connections = [];

    public ConnectionResponses Get(ConnectionInfo connection) =>
        _connections.GetValue(connection, _ => new ConnectionResponses(budget));
}

/// <summary>The memory of the waiting responses of one connection.</summary>
/// <remarks>Thread-safe, and takes no lock.</remarks>
internal sealed class ConnectionResponses(MemoryBudget budget)
{
    /// <summary>
    /// The bytes from which on the connection may send no more requests. Twice the limit of one link, so that a link that nobody
    /// reads does not stop the others. Provisional.
    /// </summary>
    /// <remarks>
    /// More can wait, for the same reason as with <see cref="ResponseLink.MaxWaitingBytes"/>.
    /// </remarks>
    public const long MaxWaitingBytes = 2L * ResponseLink.MaxWaitingBytes;

    /// <summary>What a response costs besides its content: the smallest array of a response, and roughly the objects around it.</summary>
    public const int Overhead = 256 + 64;

    private long _bytes;

    public bool IsFull => Interlocked.Read(ref _bytes) >= MaxWaitingBytes;

    /// <summary>Counts a response that starts to wait. Never refused, because its operation has already run.</summary>
    public void Add(ReadOnlyMemory<byte> response) => Change(response.Length + Overhead);

    /// <summary>Gives back what <see cref="Add"/> has counted.</summary>
    public void Release(ReadOnlyMemory<byte> response) => Change(-(response.Length + Overhead));

    private void Change(long bytes)
    {
        Interlocked.Add(ref _bytes, bytes);
        budget.Add(bytes);
    }
}
