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
    /// <summary>The part of the budget from which on the connection may send no more requests: one in this number.</summary>
    public const int BudgetShare = 4;

    /// <summary>
    /// The bytes from which on the connection may send no more requests. It depends on the budget, because waiting responses count
    /// there but are never refused. In a small budget, one client that does not read would otherwise stop the messages of all others.
    /// </summary>
    /// <remarks>
    /// More can wait, for the same reason as with <see cref="ResponseLink.MaxWaitingBytes"/>. One response therefore always fits
    /// when nothing waits, whatever its size. For that, the limit of a link must not be zero, however small the budget is.
    /// </remarks>
    public long MaxWaitingBytes { get; } = Math.Clamp(budget.LimitInBytes / BudgetShare, 2, 2L * ResponseLink.MaxWaitingBytes);

    /// <summary>
    /// The same for one link. Half of the limit of the connection, so that a link that nobody reads does not stop the others.
    /// </summary>
    public long MaxWaitingBytesOfLink => MaxWaitingBytes / 2;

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
