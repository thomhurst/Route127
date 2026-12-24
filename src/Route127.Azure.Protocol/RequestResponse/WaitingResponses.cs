using System.Runtime.CompilerServices;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>
/// The memory of the responses that wait because their client gives no credit or does not read. All nodes of a server share one
/// instance, so that the limit of a connection applies to all of its links together, and one limit to all connections.
/// </summary>
/// <remarks>Thread-safe, and takes no lock.</remarks>
internal sealed class WaitingResponses(MemoryBudget budget)
{
    /// <summary>
    /// The part of the budget from which on each connection can keep only <see cref="ConnectionResponses.LowestMaxWaitingBytes"/>:
    /// one in this number. Without it, a few clients that do not read could fill the budget together.
    /// </summary>
    public const int BudgetShare = 4;

    private long _bytes;

    // Compares by reference. An entry goes away with its connection.
    private readonly ConditionalWeakTable<ConnectionInfo, ConnectionResponses> _connections = [];

    /// <summary>The budget of the server.</summary>
    public MemoryBudget Budget => budget;

    /// <summary>The size of the budget in bytes.</summary>
    public long LimitInBytes => budget.LimitInBytes;

    /// <summary>Whether the responses of all connections together use their part of the budget.</summary>
    public bool IsFull => Interlocked.Read(ref _bytes) >= budget.LimitInBytes / BudgetShare;

    public ConnectionResponses Get(ConnectionInfo connection) =>
        _connections.GetValue(connection, _ => new ConnectionResponses(this));

    /// <summary>Counts bytes, or gives them back when the number is negative.</summary>
    public void Change(long bytes)
    {
        Interlocked.Add(ref _bytes, bytes);
        budget.Add(bytes);
    }
}

/// <summary>The memory of the waiting responses of one connection.</summary>
/// <remarks>Thread-safe, and takes no lock.</remarks>
internal sealed class ConnectionResponses(WaitingResponses all)
{
    /// <summary>The part of the budget from which on the connection may send no more requests: one in this number.</summary>
    public const int BudgetShare = 4;

    /// <summary>
    /// The value of <see cref="MaxWaitingBytes"/> while <see cref="WaitingResponses.IsFull"/>, unless the budget makes it lower
    /// anyway. As much as an outbox takes, so that a client that reads can still send several requests at once.
    /// </summary>
    public const int LowestMaxWaitingBytes = 256 * 1024;

    private readonly long _highestMaxWaitingBytes = Math.Clamp(all.LimitInBytes / BudgetShare, 2, 2L * ResponseLink.MaxWaitingBytes);

    /// <summary>
    /// The bytes from which on the connection may send no more requests. It depends on the budget, because waiting responses count
    /// there but are never refused. In a small budget, one client that does not read would otherwise stop the messages of all others.
    /// It is lower while all connections together keep too much.
    /// </summary>
    /// <remarks>
    /// More can wait, for the same reason as with <see cref="ResponseLink.MaxWaitingBytes"/>. One response therefore always fits
    /// when nothing waits, whatever its size. For that, the limit of a link must not be zero, however small the budget is.
    /// </remarks>
    public long MaxWaitingBytes => all.IsFull ? Math.Min(LowestMaxWaitingBytes, _highestMaxWaitingBytes) : _highestMaxWaitingBytes;

    /// <summary>
    /// The same for one link. Half of the limit of the connection, so that a link that nobody reads does not stop the others.
    /// </summary>
    public long MaxWaitingBytesOfLink => MaxWaitingBytes / 2;

    /// <summary>What a response costs besides its content: the smallest array of a response, and roughly the objects around it.</summary>
    public const int Overhead = 256 + 64;

    private long _bytes;

    public bool IsFull => Interlocked.Read(ref _bytes) >= MaxWaitingBytes;

    /// <summary>
    /// Counts a response that starts to wait. Never refused, because its operation has already run. Also counts the chunks of a large
    /// message, although the entity can still count them, because the response keeps them when the message goes.
    /// </summary>
    public void Add(in EncodedResponse response) => Change(response.Length + Overhead);

    /// <summary>Gives back what <see cref="Add"/> has counted.</summary>
    public void Release(in EncodedResponse response) => Change(-(response.Length + Overhead));

    private void Change(long bytes)
    {
        Interlocked.Add(ref _bytes, bytes);
        all.Change(bytes);
    }
}
