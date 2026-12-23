using System.Buffers;
using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Stores messages that become active later, and returns their sequence numbers: all of them, or none.</summary>
/// <remarks>
/// A message carries its scheduled time as an annotation, as in a normal send. Without a time in the future, it is active at
/// once. https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response#schedule-message
/// </remarks>
/// <param name="namespaceManager">Has the size limits of the entities that the requests are for.</param>
internal sealed class ScheduleMessageOperation(INamespaceManager namespaceManager) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:schedule-message";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Schedule(in request));

    private ManagementResult Schedule(scoped in ManagementRequest request)
    {
        var error = SendLimits.GetMaxMessageSize(namespaceManager, request.Entity, out var maxMessageSize);
        if (!error.IsSuccess)
        {
            return error;
        }

        if (!request.Body.TryFind("messages"u8, out var encoded))
        {
            return Invalid("The key 'messages' is missing.");
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() != AmqpType.List)
        {
            return Invalid("The value of 'messages' is not a list.");
        }

        var entries = reader.ReadList(out var count);
        if (count == 0)
        {
            return Invalid("The list 'messages' is empty.");
        }

        var items = ArrayPool<EnqueueItem>.Shared.Rent(count);
        using var batch = new DecodedBatch(items, count);
        for (var i = 0; i < count; i++)
        {
            error = ReadEntry(entries.ReadEncodedValue(), maxMessageSize, out items[i]);
            if (!error.IsSuccess)
            {
                return error with { Detail = string.Create(CultureInfo.InvariantCulture, $"Entry {i} of 'messages' is invalid. {error.Detail}") };
            }
        }

        // The reply is encoded later, so it needs an array of its own.
        var sequenceNumbers = new long[count];
        error = request.Entity.EnqueueBatch(batch.Items, sequenceNumbers);

        return error.IsSuccess ? ManagementResult.Ok((ref writer) => WriteNumbers(ref writer, sequenceNumbers)) : error;
    }

    /// <summary>Reads one message. The other keys of its entry count only for values that the message lacks.</summary>
    private static BrokerError ReadEntry(ReadOnlySpan<byte> encoded, long maxMessageSize, out EnqueueItem item)
    {
        item = default;
        if (new AmqpReader(encoded).PeekType() != AmqpType.Map)
        {
            return Invalid("It is not a map.");
        }

        var entry = new ManagementBody(encoded);
        if (!entry.TryReadRequiredBinaryOrNull("message"u8, out var message, out var isNull, out var error))
        {
            return error;
        }

        if (isNull)
        {
            return Invalid("The key 'message' is missing.");
        }

        if (message.Length > maxMessageSize)
        {
            return new BrokerError(
                BrokerErrorCode.MessageSizeExceeded,
                string.Create(CultureInfo.InvariantCulture, $"The message has {message.Length} bytes, but can have at most {maxMessageSize}."));
        }

        if (!MessageDecoder.TryDecode(message, out item, out var invalid))
        {
            // The reply has no other place for amqp:decode-error, and the request itself is valid.
            return invalid.Kind == MessageDecodeErrorKind.InvalidAmqp
                ? Invalid($"The message is not valid AMQP. {invalid.Text}")
                : new BrokerError(invalid.Code, invalid.Text);
        }

        return AddMissingValues(in entry, ref item);
    }

    private static BrokerError AddMissingValues(in ManagementBody entry, ref EnqueueItem item)
    {
        if (!entry.TryReadText("session-id"u8, out var sessionId, out var error)
            || !entry.TryReadText("partition-key"u8, out var partitionKey, out error)
            || !TryReadMessageId(in entry, out var messageId, out var messageIdLength, out error))
        {
            return error;
        }

        // The decoder has checked the values of the message, so only those that are added need a check.
        var options = item.Options;
        var invalid = MessageLimits.CheckIdentifiers(
            options.MessageId is null ? messageIdLength : 0, options.SessionId ?? sessionId, options.PartitionKey ?? partitionKey);
        if (!invalid.IsSuccess)
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        item = item with
        {
            Options = options with
            {
                MessageId = options.MessageId ?? messageId,
                SessionId = options.SessionId ?? sessionId,
                PartitionKey = options.PartitionKey ?? partitionKey,
            },
        };
        return default;
    }

    /// <summary>
    /// Reads the message id, which is null when it is missing. .NET sends null for a message without an id, and Go sends the type
    /// that the application chose.
    /// </summary>
    private static bool TryReadMessageId(in ManagementBody entry, out string? messageId, out int length, out BrokerError error)
    {
        messageId = null;
        length = 0;
        error = default;
        if (!entry.TryFind("message-id"u8, out var encoded))
        {
            return true;
        }

        try
        {
            messageId = MessageIdText.Read(encoded, out length);
            return true;
        }
        catch (AmqpDecodeException)
        {
            error = Invalid("The value of 'message-id' has the wrong type.");
            return false;
        }
    }

    /// <summary>Writes the numbers as an array. .NET and Go refuse a list.</summary>
    private static void WriteNumbers(ref AmqpWriter writer, long[] sequenceNumbers)
    {
        var map = writer.BeginMap();
        writer.WriteString("sequence-numbers"u8);
        writer.WriteInt64Array(sequenceNumbers);
        writer.EndMap(map, 1);
    }

    private static BrokerError Invalid(string detail) => new(BrokerErrorCode.InvalidArgument, detail);
}
