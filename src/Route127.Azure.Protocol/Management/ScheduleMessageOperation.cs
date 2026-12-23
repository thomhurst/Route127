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
internal sealed class ScheduleMessageOperation : IManagementOperation
{
    /// <summary>The most messages in one request. Our own choice, so that one request can also cancel all of them.</summary>
    internal const int MaxMessages = ReceiveBySequenceNumberOperation.MaxSequenceNumbers;

    private static readonly MessageRewriter Rewriter = new();

    /// <inheritdoc/>
    public string Name => "com.microsoft:schedule-message";

    /// <inheritdoc/>
    public bool IsTransactional => true;

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct)
    {
        var result = Schedule(in request, out var count);
        if (result.Error.IsSuccess)
        {
            request.Metrics?.OnReceived(count);
        }
        else if (count > 0)
        {
            request.Metrics?.OnRejected(result.Error.Code, count);
        }

        return new(result);
    }

    /// <summary>Stores the messages. The count is 0 when the request is refused before its messages are counted.</summary>
    private static ManagementResult Schedule(scoped in ManagementRequest request, out int count)
    {
        // Counted first, so that metrics include what an entity refuses that accepts no messages. That refusal still comes first.
        var error = CountEntries(in request, out var entries, out count);
        var limit = request.Entity.GetSendLimit();
        if (!limit.IsSuccess)
        {
            return limit.Error;
        }

        if (!error.IsSuccess)
        {
            return error;
        }

        if (count > MaxMessages)
        {
            return new BrokerError(
                BrokerErrorCode.ArgumentOutOfRange,
                string.Create(CultureInfo.InvariantCulture, $"The list 'messages' has {count} entries, but can have at most {MaxMessages}."));
        }

        var items = ArrayPool<EnqueueItem>.Shared.Rent(count);
        using var batch = new DecodedBatch(items, count);
        for (var i = 0; i < count; i++)
        {
            error = ReadEntry(entries.ReadEncodedValue(), request.Large?.GetMessage(i) ?? default, limit.Value, out items[i]);
            if (!error.IsSuccess)
            {
                return error with { Detail = string.Create(CultureInfo.InvariantCulture, $"Entry {i} of 'messages' is invalid. {error.Detail}") };
            }
        }

        // The reply is encoded later, so it needs an array of its own.
        var sequenceNumbers = new long[count];
        request.Large?.BeginReceive(batch.Items);
        try
        {
            error = request.Entity.EnqueueBatch(batch.Items, sequenceNumbers, request.Transaction);
        }
        finally
        {
            request.Large?.EndReceive(batch.Items);
        }

        return error.IsSuccess ? ManagementResult.Ok((ref writer) => WriteNumbers(ref writer, sequenceNumbers)) : error;
    }

    private static BrokerError CountEntries(scoped in ManagementRequest request, out AmqpReader entries, out int count)
    {
        entries = default;
        count = 0;
        if (!request.Body.TryFind("messages"u8, out var encoded))
        {
            return Invalid("The key 'messages' is missing.");
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() != AmqpType.List)
        {
            return Invalid("The value of 'messages' is not a list.");
        }

        entries = reader.ReadList(out count);

        return count == 0 ? Invalid("The list 'messages' is empty.") : default;
    }

    /// <summary>Reads one message. The other keys of its entry count only for values that the message lacks.</summary>
    /// <param name="encoded">The entry.</param>
    /// <param name="chunks">The message of a <see cref="LargeRequest"/>. The one in the entry is then empty. Otherwise empty.</param>
    /// <param name="maxMessageSize">The limit of the entity.</param>
    /// <param name="item">The message.</param>
    private static BrokerError ReadEntry(ReadOnlySpan<byte> encoded, in ReadOnlySequence<byte> chunks, long maxMessageSize, out EnqueueItem item)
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

        var length = chunks.IsEmpty ? message.Length : chunks.Length;
        error = CheckSize(length, maxMessageSize);
        if (!error.IsSuccess)
        {
            return error;
        }

        // An id from the entry wins over a new one.
        var addMissingId = !entry.TryFind("message-id"u8, out _);
        if (!(chunks.IsEmpty
            ? MessageDecoder.TryDecode(message, addMissingId, out item, out var invalid)
            : MessageDecoder.TryDecode(chunks, addMissingId, out item, out invalid)))
        {
            return new BrokerError(invalid.Code, invalid.Text);
        }

        // The values of the entry count towards the size. A new id does not, as in a normal send, because the client did not send it.
        var decodedLength = item.Message.Length;
        error = AddMissingValues(in entry, ref item);

        return error.IsSuccess ? CheckSize(length + item.Message.Length - decodedLength, maxMessageSize) : error;
    }

    private static BrokerError CheckSize(long size, long maxMessageSize) => size > maxMessageSize
        ? new BrokerError(
            BrokerErrorCode.MessageSizeExceeded,
            string.Create(CultureInfo.InvariantCulture, $"The message has {size} bytes, but can have at most {maxMessageSize}."))
        : default;

    /// <summary>
    /// Adds the values to the message too, so that receivers see them. The SDKs repeat what the message has, which adds nothing.
    /// </summary>
    private static BrokerError AddMissingValues(in ManagementBody entry, ref EnqueueItem item)
    {
        if (!entry.TryReadText("session-id"u8, out var sessionId, out var error)
            || !entry.TryReadText("partition-key"u8, out var partitionKey, out error)
            || !TryReadMessageId(in entry, out var messageId, out var encodedId, out var messageIdLength, out error))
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

        List<PropertyChange>? changes = null;
        if (options.MessageId is null && messageId is not null)
        {
            // As the client encoded it, because the text of a binary id can be longer than an id may be.
            AddChange("MessageId", PropertyValue.FromEncoded(encodedId.ToArray()), ref changes);
        }

        options = options with
        {
            MessageId = options.MessageId ?? messageId,
            SessionId = AddMissing("SessionId", options.SessionId, sessionId, ref changes),
            PartitionKey = AddMissing("PartitionKey", options.PartitionKey, partitionKey, ref changes),
        };
        if (changes is not null)
        {
            var rewritten = Rewriter.Apply(item.Message, changes);
            if (!rewritten.IsSuccess)
            {
                return rewritten.Error;
            }

            item = new EnqueueItem(rewritten.Value, options);
        }

        return default;
    }

    /// <summary>Returns the value of the message, or else that of the entry, which is then a change of the message.</summary>
    private static string? AddMissing(string name, string? own, string? added, ref List<PropertyChange>? changes)
    {
        if (own is null && added is not null)
        {
            AddChange(name, PropertyValue.FromString(added), ref changes);
        }

        return own ?? added;
    }

    private static void AddChange(string name, PropertyValue value, ref List<PropertyChange>? changes) =>
        (changes ??= []).Add(new PropertyChange(name, IsSystem: true, IsRemoval: false, value));

    /// <summary>
    /// Reads the message id, which is null when it is missing. .NET sends null for a message without an id, and Go sends the type
    /// that the application chose.
    /// </summary>
    private static bool TryReadMessageId(
        in ManagementBody entry, out string? messageId, out ReadOnlySpan<byte> encoded, out int length, out BrokerError error)
    {
        messageId = null;
        length = 0;
        error = default;
        if (!entry.TryFind("message-id"u8, out encoded))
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
