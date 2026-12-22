using System.Globalization;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Rules;

/// <summary>Reads the rule in an <c>add-rule</c> request.</summary>
/// <remarks>
/// The keys are those that the SDKs send:
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpRuleManager.cs#L228-L313
/// Everything that would be lost is refused, because a rule without one of its conditions matches too much.
/// </remarks>
internal static class RuleDescriptionReader
{
    private const int MaxNameLength = 50;

    // Our own limit. It bounds what a request can cost.
    private const int MaxProperties = 1_000;

    /// <summary>
    /// Returns the rule, or <see cref="BrokerErrorCode.InvalidArgument"/>. No input causes an exception. Does not check the
    /// expressions, or that a correlation filter has a condition. <see cref="IRuleCompiler"/> does.
    /// </summary>
    /// <param name="name">The encoded <c>rule-name</c>, or empty when the request has none.</param>
    /// <param name="description">The encoded <c>rule-description</c>, or empty when the request has none.</param>
    public static BrokerResult<RuleDescription> Read(ReadOnlySpan<byte> name, ReadOnlySpan<byte> description)
    {
        string? error;
        RuleDescription? rule;
        try
        {
            error = ReadRule(name, description, out rule);
        }
        catch (AmqpDecodeException exception)
        {
            error = $"The rule cannot be decoded. {exception.Message}";
            rule = null;
        }

        return error is null
            ? new BrokerResult<RuleDescription>(default, rule)
            : new BrokerResult<RuleDescription>(new BrokerError(BrokerErrorCode.InvalidArgument, error), null);
    }

    /// <summary>Returns the reason why no rule can have a name, or null. The broker checks the characters of a new name.</summary>
    public static string? CheckName(string? name)
    {
        if (string.IsNullOrEmpty(name))
        {
            return "The name of the rule is missing or empty.";
        }

        return name.Length > MaxNameLength ? Invariant($"The name of the rule has more than {MaxNameLength} characters.") : null;
    }

    // This method and those below return the reason of a refusal, or null.
    private static string? ReadRule(ReadOnlySpan<byte> name, ReadOnlySpan<byte> description, out RuleDescription? rule)
    {
        rule = null;
        if (!name.IsEmpty)
        {
            AmqpReader.Validate(name);
        }

        if (ReadText(name, "rule-name", out var ruleName) is { } nameError)
        {
            return nameError;
        }

        if (CheckName(ruleName) is { } invalidName)
        {
            return invalidName;
        }

        if (!description.IsEmpty)
        {
            AmqpReader.Validate(description);
        }

        // The rule-name in the description repeats the one of the request, and is ignored.
        Span<Range> fields = stackalloc Range[4];
        if (ReadFields(
            description, "rule-description", ["sql-filter", "correlation-filter", "sql-rule-action", "rule-name"], fields) is { } mapError)
        {
            return mapError;
        }

        if (ReadFilter(description[fields[0]], description[fields[1]], out var filter) is { } filterError)
        {
            return filterError;
        }

        RuleAction? action = null;
        var encodedAction = description[fields[2]];
        if (!IsAbsent(encodedAction))
        {
            if (ReadExpression(encodedAction, "sql-rule-action", out var expression) is { } actionError)
            {
                return actionError;
            }

            action = new RuleAction(expression);
        }

        rule = new RuleDescription(ruleName!, filter!, action);
        return null;
    }

    private static string? ReadFilter(ReadOnlySpan<byte> sql, ReadOnlySpan<byte> correlation, out RuleFilter? filter)
    {
        filter = null;
        if (IsAbsent(sql) == IsAbsent(correlation))
        {
            return IsAbsent(sql) ? "The rule has no filter." : "The rule has two filters. Only one is allowed.";
        }

        if (IsAbsent(sql))
        {
            return ReadCorrelationFilter(correlation, out filter);
        }

        if (ReadExpression(sql, "sql-filter", out var expression) is { } error)
        {
            return error;
        }

        filter = new SqlFilter(expression);
        return null;
    }

    private static string? ReadCorrelationFilter(ReadOnlySpan<byte> encoded, out RuleFilter? filter)
    {
        filter = null;
        Span<Range> fields = stackalloc Range[9];
        var error = ReadFields(
            encoded,
            "correlation-filter",
            [
                "correlation-id", "message-id", "to", "reply-to", "label", "session-id", "reply-to-session-id", "content-type",
                "properties",
            ],
            fields);
        if (error is not null)
        {
            return error;
        }

        if ((error = ReadText(encoded[fields[0]], "correlation-id", out var correlationId)) is not null
            || (error = ReadText(encoded[fields[1]], "message-id", out var messageId)) is not null
            || (error = ReadText(encoded[fields[2]], "to", out var to)) is not null
            || (error = ReadText(encoded[fields[3]], "reply-to", out var replyTo)) is not null
            || (error = ReadText(encoded[fields[4]], "label", out var label)) is not null
            || (error = ReadText(encoded[fields[5]], "session-id", out var sessionId)) is not null
            || (error = ReadText(encoded[fields[6]], "reply-to-session-id", out var replyToSessionId)) is not null
            || (error = ReadText(encoded[fields[7]], "content-type", out var contentType)) is not null
            || (error = ReadProperties(encoded[fields[8]], out var properties)) is not null)
        {
            return error;
        }

        filter = new CorrelationFilter
        {
            CorrelationId = correlationId,
            MessageId = messageId,
            To = to,
            ReplyTo = replyTo,
            Label = label,
            SessionId = sessionId,
            ReplyToSessionId = replyToSessionId,
            ContentType = contentType,
            Properties = properties,
        };
        return null;
    }

    private static string? ReadProperties(ReadOnlySpan<byte> encoded, out Dictionary<string, PropertyValue>? properties)
    {
        properties = null;
        if (IsAbsent(encoded))
        {
            return null;
        }

        if (!IsMap(encoded))
        {
            return "The value of 'properties' is not a map.";
        }

        var map = new AmqpMapReader(encoded);
        if (map.Count > MaxProperties)
        {
            return Invariant($"The correlation filter has more than {MaxProperties} properties.");
        }

        // Clients can have names that differ only in case, so these are separate conditions.
        var result = new Dictionary<string, PropertyValue>(map.Count, StringComparer.Ordinal);
        while (map.MoveNext())
        {
            if (!IsText(map.Key))
            {
                return "The name of a property is not a string.";
            }

            var name = new AmqpReader(map.Key).ReadString();
            if (!TryReadValue(map.Value, out var value))
            {
                return $"The type or value of the property '{ClientText.CleanName(name)}' is not supported in a correlation filter.";
            }

            if (!result.TryAdd(name, value))
            {
                return $"The property '{ClientText.CleanName(name)}' occurs more than once.";
            }
        }

        properties = result;
        return null;
    }

    private static bool TryReadValue(ReadOnlySpan<byte> encoded, out PropertyValue value)
    {
        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            // Filters do not care about the width, but a client that lists the rule gets the type back.
            case AmqpType.Byte or AmqpType.UByte or AmqpType.Short or AmqpType.UShort or AmqpType.Int:
                value = PropertyValue.FromInt32(reader.ReadInt32());
                return true;
            case AmqpType.Timestamp when !AmqpTimestamp.IsInRange(reader.ReadTimestamp()):
                value = default;
                return false;
            default:
                value = PropertyValueCodec.Read(encoded);
                return value.Kind != PropertyValueKind.Encoded;
        }
    }

    private static string? ReadExpression(ReadOnlySpan<byte> encoded, string name, out string expression)
    {
        expression = "";
        Span<Range> fields = stackalloc Range[1];
        if (ReadFields(encoded, name, ["expression"], fields) is { } mapError)
        {
            return mapError;
        }

        if (ReadText(encoded[fields[0]], "expression", out var text) is { } textError)
        {
            return textError;
        }

        if (text is null)
        {
            return $"The '{name}' has no expression.";
        }

        expression = text;
        return null;
    }

    /// <summary>Finds the values in a map. Refuses keys that are unknown or occur twice, because their values would be lost.</summary>
    /// <param name="encoded">The valid encoded map, or empty.</param>
    /// <param name="mapName">The name of the map for the error.</param>
    /// <param name="keys">The allowed keys.</param>
    /// <param name="values">Receives where the value of each key is in <paramref name="encoded"/>. Empty for an absent key.</param>
    private static string? ReadFields(
        ReadOnlySpan<byte> encoded, string mapName, scoped ReadOnlySpan<string> keys, scoped Span<Range> values)
    {
        values.Clear();
        if (!IsMap(encoded))
        {
            return $"The '{mapName}' is missing or is not a map.";
        }

        var map = new AmqpMapReader(encoded);
        while (map.MoveNext())
        {
            if (!IsText(map.Key))
            {
                return $"A key in '{mapName}' is not a string.";
            }

            var key = new AmqpReader(map.Key).ReadUtf8();
            var index = 0;
            while (index < keys.Length && !Ascii.Equals(key, keys[index]))
            {
                index++;
            }

            if (index == keys.Length)
            {
                return $"The key '{ClientText.CleanName(Encoding.UTF8.GetString(key))}' in '{mapName}' is not supported.";
            }

            // An encoded value has at least one byte, also when it is null.
            if (!values[index].Equals(default))
            {
                return $"The key '{keys[index]}' occurs more than once in '{mapName}'.";
            }

            encoded.Overlaps(map.Value, out var start);
            values[index] = new Range(start, start + map.Value.Length);
        }

        return null;
    }

    private static string? ReadText(ReadOnlySpan<byte> encoded, string name, out string? text)
    {
        text = null;
        if (IsAbsent(encoded))
        {
            return null;
        }

        if (!IsText(encoded))
        {
            return $"The value of '{name}' is not a string.";
        }

        text = new AmqpReader(encoded).ReadString();
        return null;
    }

    /// <summary>Whether a value is missing or null, which mean the same in a request.</summary>
    private static bool IsAbsent(ReadOnlySpan<byte> encoded) =>
        encoded.IsEmpty || new AmqpReader(encoded).PeekType() == AmqpType.Null;

    private static bool IsMap(ReadOnlySpan<byte> encoded) =>
        !encoded.IsEmpty && new AmqpReader(encoded).PeekType() == AmqpType.Map;

    private static bool IsText(ReadOnlySpan<byte> encoded) =>
        new AmqpReader(encoded).PeekType() is AmqpType.String or AmqpType.Symbol;

    private static string Invariant(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
