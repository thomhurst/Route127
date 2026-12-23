using Microsoft.Extensions.Logging;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Logging;

namespace Route127.Azure.Protocol.Transactions;

/// <summary>The transaction coordinator, to which clients open a link to start and end transactions.</summary>
/// <remarks>AMQP 1.0 part 4, https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html</remarks>
internal sealed partial class CoordinatorNode(
    ITransactionManager transactions, TransferGroups transferGroups, TimeProvider connectionClock, ILogger logger) : ILinkNode
{
    /// <summary>The number of commands that a client may send ahead on one link. Our own choice.</summary>
    internal const uint CommandCredit = 100;

    // Our own choice. A command has less than 100 bytes, but a client can add sections such as properties.
    private const ulong MaxCommandSize = 64 * 1024;

    // For all links together. 10 is our own choice.
    private readonly LogLimit _lostWarnings = new(events: 10);

    /// <inheritdoc/>
    public bool TryAttach(AttachContext context, CancellationToken ct, out ValueTask<LinkAttachResult> result)
    {
        if (!context.IsCoordinator)
        {
            result = default;
            return false;
        }

        transferGroups.OnCoordinatorLink(context.SessionKey);
        context.Link.GrantCredit(CommandCredit);
        result = new(new LinkAttachResult
        {
            Incoming = new CoordinatorLink(transactions, context.Link, context.Connection, connectionClock, _lostWarnings, logger),
            MaxMessageSize = MaxCommandSize,
        });
        return true;
    }

    /// <inheritdoc cref="ILinkEndpointResolver.OnSettlementLost"/>
    public void OnSettlementLost(ConnectionInfo connection, ReadOnlySpan<byte> transactionId)
    {
        // An unknown one cannot commit anyway.
        if (transactions.Find(connection, transactionId).Value is { } transaction)
        {
            transactions.RefuseCommit(transaction);
            LogSettlementLost(logger, connection.ConnectionId);
        }
    }

    /// <summary>Rolls back the transactions of a connection that has ended. Called after its last link has ended.</summary>
    /// <param name="connection">The object that the host passed to the engine.</param>
    public void OnConnectionEnded(ConnectionInfo connection) => transactions.RollbackAll(connection);

    [LoggerMessage(EventId = 18, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the client settled a message in a transaction after the receiver had closed. The transaction cannot commit.")]
    private static partial void LogSettlementLost(ILogger logger, string connectionId);
}
