using System.Diagnostics.CodeAnalysis;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Turns the outcome that a client gives a delivery into a settlement.</summary>
internal static class DispositionMapper
{
    /// <summary>Reads an outcome. The caller has checked that it does not belong to a transaction.</summary>
    /// <param name="outcome">The outcome.</param>
    /// <param name="settlement">How to settle the message.</param>
    /// <param name="error">Why the outcome is refused, or the default value.</param>
    /// <returns>False when the outcome is refused.</returns>
    public static bool TryMap(in DeliveryOutcome outcome, out Settlement settlement, out BrokerError error)
    {
        error = default;
        switch (outcome.Kind)
        {
            case OutcomeKind.Accepted:
                settlement = new Settlement(SettlementKind.Complete);
                return true;

            case OutcomeKind.Released:
                settlement = new Settlement(SettlementKind.Release);
                return true;

            case OutcomeKind.Modified:
                // The field undeliverable-here is what tells deferring from abandoning. The field delivery-failed does not matter:
                // .NET and Java leave it out, Go sends false and Python true, and all of them mean the same.
                var isRead = TryReadChanges(outcome.EncodedInfo, isDeadLetter: false, out var changes, out _, out _, out error);
                settlement = new Settlement(outcome.UndeliverableHere ? SettlementKind.Defer : SettlementKind.Abandon)
                {
                    PropertiesToModify = changes,
                };
                return isRead;

            case OutcomeKind.Rejected:
                return TryMapRejected(outcome.EncodedInfo, out settlement, out error);

            default:
                settlement = default;
                error = new BrokerError(BrokerErrorCode.InvalidArgument, "The outcome cannot settle a message.");
                return false;
        }
    }

    private static bool TryMapRejected(ReadOnlySpan<byte> info, out Settlement settlement, out BrokerError error)
    {
        settlement = default;
        if (!TryReadChanges(info, isDeadLetter: true, out var changes, out var reason, out var description, out error))
        {
            return false;
        }

        settlement = new Settlement(SettlementKind.DeadLetter)
        {
            DeadLetterReason = reason,
            DeadLetterDescription = description,
            PropertiesToModify = changes,
        };
        return true;
    }

    private static bool TryReadChanges(
        ReadOnlySpan<byte> encoded, bool isDeadLetter, out List<PropertyChange>? changes, out string? reason, out string? description,
        out BrokerError error)
    {
        changes = null;
        reason = null;
        description = null;
        error = default;
        if (encoded.IsEmpty)
        {
            return true;
        }

        string? refusal;
        try
        {
            // The values become part of a message that others have to read.
            AmqpReader.Validate(encoded);
            changes = isDeadLetter
                ? PropertyChangeReader.ReadDeadLetter(encoded, out reason, out description, out refusal)
                : PropertyChangeReader.Read(encoded, out refusal);
        }
        catch (AmqpDecodeException exception)
        {
            // The message of the exception has no values from the client.
            refusal = exception.Message;
        }

        if (refusal is not null)
        {
            error = new BrokerError(BrokerErrorCode.InvalidArgument, $"The properties to modify are invalid. {refusal}");
            return false;
        }

        return true;
    }
}
