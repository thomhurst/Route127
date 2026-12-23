using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;
using Route127.Logging;

namespace Route127.Azure.Protocol.Transactions;

/// <summary>Starts and ends transactions for one client link.</summary>
/// <remarks>
/// A transaction belongs to the connection, so every coordinator link of the connection can end it. The link on which it was
/// declared rolls it back when that link ends. Only the read loop of the connection calls this class, so it has no lock.
/// </remarks>
internal sealed partial class CoordinatorLink(
    ITransactionManager transactions, IAmqpLink link, ConnectionInfo connection, TimeProvider connectionClock, LogLimit lostWarnings,
    ILogger logger) : IIncomingLink
{
    /// <summary>
    /// The number of active transactions that were declared on one link. Our own choice. .NET uses one link for all
    /// transactions of a client, so it has to be well above the number that an application has at the same time.
    /// </summary>
    internal const int MaxActiveTransactions = 1_000;

    // The ids of the transactions that were declared here, and not the transactions, so that the link does not keep what they
    // hold. Some can have ended: by a time-out, or by a discharge on another link.
    private readonly List<ReadOnlyMemory<byte>> _declared = [];

    /// <inheritdoc/>
    /// <remarks>
    /// Completes each command before it returns. .NET sends a rollback without waiting for the answer, and can settle the same
    /// message again in the next frame.
    /// </remarks>
    public void OnMessage(in IncomingDelivery delivery)
    {
        var reason = Execute(in delivery, out var declaredId);
        if (!reason.IsSuccess)
        {
            Refuse(in delivery, ErrorMapper.Map(reason, default, connectionClock.GetUtcNow()).Error);
            return;
        }

        if (!delivery.Settled)
        {
            // Java accepts nothing but exactly these two outcomes.
            // https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/core/azure-core-amqp/src/main/java/com/azure/core/amqp/implementation/TransactionCoordinator.java#L62-L105
            link.Settle(delivery.DeliveryId, declaredId.IsEmpty
                ? new DeliveryOutcome { Kind = OutcomeKind.Accepted }
                : new DeliveryOutcome { Kind = OutcomeKind.Declared, TransactionId = declaredId.Span });
        }
    }

    /// <inheritdoc/>
    public void OnDetached()
    {
        foreach (var id in _declared)
        {
            if (transactions.Find(connection, id.Span).Value is { } transaction)
            {
                // An error means that the transaction has just ended in another way.
                transactions.Discharge(transaction, fail: true);
            }
        }

        _declared.Clear();
    }

    /// <summary>Carries out a command, and returns the reason why it failed, or success.</summary>
    /// <param name="delivery">The message with the command.</param>
    /// <param name="declaredId">The id of a new transaction, or empty after a discharge.</param>
    private BrokerError Execute(in IncomingDelivery delivery, out ReadOnlyMemory<byte> declaredId)
    {
        declaredId = default;
        if (delivery.MessageFormat != 0)
        {
            return new BrokerError(BrokerErrorCode.NotSupported, "The message format is not supported.");
        }

        if (!delivery.TransactionId.IsEmpty)
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "A command to the coordinator cannot be part of a transaction.");
        }

        bool isDeclare;
        AmqpDeclare declare = default;
        AmqpDischarge discharge = default;
        try
        {
            var command = ReadCommand(delivery.Payload);
            switch (AmqpDescriptor.Peek(command).Code)
            {
                case AmqpDescriptor.Declare:
                    isDeclare = true;
                    declare = AmqpDeclare.Decode(command);
                    break;
                case AmqpDescriptor.Discharge:
                    isDeclare = false;
                    discharge = AmqpDischarge.Decode(command);
                    break;
                default:
                    throw new AmqpDecodeException("The body is neither a declare nor a discharge.");
            }
        }
        catch (AmqpDecodeException exception)
        {
            // The message of the exception has no values from the client.
            return new BrokerError(BrokerErrorCode.InvalidArgument, $"The command is not valid. {exception.Message}");
        }

        return isDeclare
            ? Declare(hasGlobalId: !declare.GlobalId.IsEmpty, delivery.Settled, out declaredId)
            : Discharge(discharge.TransactionId, discharge.Fail ?? false);
    }

    /// <summary>Returns the encoded value in the body.</summary>
    private static ReadOnlySpan<byte> ReadCommand(ReadOnlySpan<byte> message)
    {
        var layout = SectionScanner.Scan(message);
        if (layout.BodyKind != AmqpBodyKind.Value)
        {
            throw new AmqpDecodeException("The body of a command must be one amqp-value section.");
        }

        var section = new AmqpReader(layout.Body.Slice(message));
        section.ReadDescriptor();
        return section.Remaining;
    }

    private BrokerError Declare(bool hasGlobalId, bool isSettled, out ReadOnlyMemory<byte> id)
    {
        id = default;
        if (hasGlobalId)
        {
            return new BrokerError(BrokerErrorCode.NotSupported, "Global transactions are not supported.");
        }

        if (isSettled)
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "A declare that is already settled has no reply to carry the transaction id.");
        }

        if (_declared.Count >= MaxActiveTransactions)
        {
            _declared.RemoveAll(declared => transactions.Find(connection, declared.Span).Value is null);
            if (_declared.Count >= MaxActiveTransactions)
            {
                return new BrokerError(
                    BrokerErrorCode.QuotaExceeded,
                    $"The maximum number of '{MaxActiveTransactions}' active transactions per coordinator link has been reached.");
            }
        }

        // The connection has a limit as well, for all of its links together.
        var (reason, transaction) = transactions.Begin(connection);
        if (transaction is null)
        {
            return reason;
        }

        id = transaction.Id;
        _declared.Add(id);
        return default;
    }

    private BrokerError Discharge(ReadOnlySpan<byte> id, bool fail)
    {
        var (reason, transaction) = transactions.Find(connection, id);
        if (transaction is null)
        {
            // Either it is unknown, or it took too long.
            Forget(id);
            return reason;
        }

        // The transaction has ended afterwards, also when the commit fails.
        var error = transactions.Discharge(transaction, fail);
        Forget(id);
        return error;
    }

    private void Forget(ReadOnlySpan<byte> id)
    {
        for (var i = _declared.Count - 1; i >= 0; i--)
        {
            if (_declared[i].Span.SequenceEqual(id))
            {
                _declared[i] = _declared[^1];
                _declared.RemoveAt(_declared.Count - 1);
                return;
            }
        }
    }

    private void Refuse(in IncomingDelivery delivery, in AmqpErrorInfo error)
    {
        // The client does not learn about a settled one, so the log has to tell.
        if (delivery.Settled && lostWarnings.TryTake(connectionClock, out var unlogged))
        {
            LogLost(logger, connection.ConnectionId, error.Condition, error.Description, unlogged);
            return;
        }

        if (!delivery.Settled)
        {
            link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = error });
        }

        LogRefused(logger, connection.ConnectionId, error.Condition, error.Description);
    }

    [LoggerMessage(EventId = 11, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: refused a transaction command with {Condition}: {Description}")]
    private static partial void LogRefused(ILogger logger, string connectionId, string condition, string? description);

    [LoggerMessage(EventId = 12, Level = LogLevel.Warning, Message = "Connection {ConnectionId}: a settled transaction command failed with {Condition}: {Description} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void LogLost(
        ILogger logger, string connectionId, string condition, string? description, long unloggedWarnings);
}
