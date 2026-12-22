using System.Text;

namespace Route127.Amqp.Server.Links;

/// <summary>Converts between encoded delivery states and <see cref="DeliveryOutcome"/>.</summary>
internal static class OutcomeCodec
{
    /// <summary>Reads the state of a disposition. The spans of the result point into it.</summary>
    /// <param name="state">The encoded state, or empty.</param>
    /// <param name="isFinal">False when there is no state, or when it only tells how much has arrived.</param>
    public static DeliveryOutcome Decode(ReadOnlySpan<byte> state, out bool isFinal)
    {
        isFinal = !state.IsEmpty;
        if (state.IsEmpty)
        {
            return default;
        }

        switch (AmqpDescriptor.Peek(state).Code)
        {
            case AmqpDescriptor.Received:
                AmqpReceived.Decode(state);
                isFinal = false;
                return default;
            case AmqpDescriptor.TransactionalState:
                return DecodeOutcome(AmqpTransactionalState.Decode(state).Outcome, DecodeTransactionId(state));
            default:
                return DecodeOutcome(state, transactionId: default);
        }
    }

    /// <summary>Reads the id from an encoded transactional state.</summary>
    public static ReadOnlySpan<byte> DecodeTransactionId(ReadOnlySpan<byte> state)
    {
        var transactionId = AmqpTransactionalState.Decode(state).TransactionId;

        // For the endpoint, an empty id means that there is no transaction. The work would then not be rolled back.
        return transactionId.IsEmpty ? throw new AmqpDecodeException("The transaction id is empty.") : transactionId;
    }

    /// <summary>Writes an outcome as a delivery state, or null when there is none.</summary>
    /// <param name="writer">The output.</param>
    /// <param name="outcome">The outcome.</param>
    /// <param name="withDetails">Whether to write the texts and maps, which can be too large for a frame.</param>
    public static void Write(ref AmqpWriter writer, scoped in DeliveryOutcome outcome, bool withDetails)
    {
        if (outcome.TransactionId.IsEmpty || outcome.Kind == OutcomeKind.Declared)
        {
            WriteOutcome(ref writer, outcome, withDetails);
            return;
        }

        writer.WriteDescriptor(AmqpDescriptor.TransactionalState);
        var list = writer.BeginList();
        writer.WriteBinary(outcome.TransactionId);
        WriteOutcome(ref writer, outcome, withDetails);
        writer.EndList(list, 2);
    }

    private static DeliveryOutcome DecodeOutcome(ReadOnlySpan<byte> encoded, ReadOnlySpan<byte> transactionId)
    {
        if (encoded.IsEmpty)
        {
            return new DeliveryOutcome { TransactionId = transactionId };
        }

        switch (AmqpDescriptor.Peek(encoded).Code)
        {
            case AmqpDescriptor.Accepted:
                AmqpAccepted.Decode(encoded);
                return new DeliveryOutcome { Kind = OutcomeKind.Accepted, TransactionId = transactionId };
            case AmqpDescriptor.Released:
                AmqpReleased.Decode(encoded);
                return new DeliveryOutcome { Kind = OutcomeKind.Released, TransactionId = transactionId };
            case AmqpDescriptor.Modified:
                var modified = AmqpModified.Decode(encoded);
                return new DeliveryOutcome
                {
                    Kind = OutcomeKind.Modified,
                    UndeliverableHere = modified.UndeliverableHere ?? false,
                    EncodedInfo = modified.MessageAnnotations,
                    TransactionId = transactionId,
                };
            case AmqpDescriptor.Rejected:
                var encodedError = AmqpRejected.Decode(encoded).Error;
                if (encodedError.IsEmpty)
                {
                    return new DeliveryOutcome { Kind = OutcomeKind.Rejected, TransactionId = transactionId };
                }

                var error = AmqpError.Decode(encodedError);
                return new DeliveryOutcome
                {
                    Kind = OutcomeKind.Rejected,
                    Error = new AmqpErrorInfo(
                        Encoding.ASCII.GetString(error.Condition),
                        error.Description.HasValue ? Encoding.UTF8.GetString(error.Description.Value) : null),
                    EncodedInfo = error.Info,
                    TransactionId = transactionId,
                };
            default:
                throw new AmqpDecodeException("The delivery state is not valid here.");
        }
    }

    private static void WriteOutcome(ref AmqpWriter writer, scoped in DeliveryOutcome outcome, bool withDetails)
    {
        switch (outcome.Kind)
        {
            case OutcomeKind.Accepted:
                writer.WriteEncoded(AmqpAccepted.Encoded);
                break;
            case OutcomeKind.Released:
                writer.WriteEncoded(AmqpReleased.Encoded);
                break;
            case OutcomeKind.Rejected:
                writer.WriteDescriptor(AmqpDescriptor.Rejected);
                var list = writer.BeginList();
                if (outcome.Error is { } error)
                {
                    AmqpError.Write(ref writer, error.Condition, withDetails ? error.Description : null, withDetails ? outcome.EncodedInfo : default);
                }
                else
                {
                    writer.WriteNull();
                }

                writer.EndList(list, 1);
                break;
            case OutcomeKind.Modified:
                new AmqpModified
                {
                    UndeliverableHere = outcome.UndeliverableHere ? true : null,
                    MessageAnnotations = withDetails ? outcome.EncodedInfo : default,
                }.WriteTo(ref writer);
                break;
            case OutcomeKind.Declared:
                new AmqpDeclared { TransactionId = outcome.TransactionId }.WriteTo(ref writer);
                break;
            default:
                writer.WriteNull();
                break;
        }
    }
}
