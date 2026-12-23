using System.Diagnostics.CodeAnalysis;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Turns the outcome that a client gives a delivery into a settlement.</summary>
internal static class DispositionMapper
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpMessageConstants.cs#L32-L39
    private const string ReasonProperty = "DeadLetterReason";
    private const string DescriptionProperty = "DeadLetterErrorDescription";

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

            case OutcomeKind.Modified when outcome.UndeliverableHere:
                // https://github.com/thomhurst/Route127/issues/29
                settlement = default;
                error = new BrokerError(BrokerErrorCode.NotSupported, "Deferring messages is not supported yet.");
                return false;

            case OutcomeKind.Modified:
                // The field delivery-failed does not matter: .NET and Java leave it out, Go sends false and Python true, and all
                // of them mean the same.
                var isRead = TryReadChanges(outcome.EncodedInfo, out var changes, out error);
                settlement = new Settlement(SettlementKind.Abandon) { PropertiesToModify = changes };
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
        if (!TryReadChanges(info, out var changes, out error))
        {
            return false;
        }

        settlement = new Settlement(SettlementKind.DeadLetter)
        {
            DeadLetterReason = TakeText(changes, ReasonProperty),
            DeadLetterDescription = TakeText(changes, DescriptionProperty),
            PropertiesToModify = changes is { Count: > 0 } ? changes : null,
        };
        return true;
    }

    private static bool TryReadChanges(ReadOnlySpan<byte> encoded, out List<PropertyChange>? changes, out BrokerError error)
    {
        changes = null;
        error = default;
        if (encoded.IsEmpty)
        {
            return true;
        }

        string? reason;
        try
        {
            // The values become part of a message that others have to read.
            AmqpReader.Validate(encoded);
            changes = PropertyChangeReader.Read(encoded, out reason);
        }
        catch (AmqpDecodeException exception)
        {
            // The message of the exception has no values from the client.
            reason = exception.Message;
        }

        if (reason is not null)
        {
            error = new BrokerError(BrokerErrorCode.InvalidArgument, $"The properties to modify are invalid. {reason}");
            return false;
        }

        return true;
    }

    /// <summary>
    /// Removes a change with a text and returns the text. A value of another type stays a change, because that keeps its type.
    /// </summary>
    private static string? TakeText(List<PropertyChange>? changes, string name)
    {
        var index = changes?.FindIndex(change => change.Name == name && change.Value.Kind == PropertyValueKind.String) ?? -1;
        if (index < 0)
        {
            return null;
        }

        var text = (string?)changes![index].Value.Reference;
        changes.RemoveAt(index);
        return text;
    }
}
