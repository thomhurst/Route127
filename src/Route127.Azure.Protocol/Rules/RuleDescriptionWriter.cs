using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Rules;

/// <summary>Writes a rule as the described list in the response to an <c>enumerate-rules</c> request.</summary>
/// <remarks>
/// Every field is written, with null for one that is not set, because the SDKs read some of them without a check.
/// https://github.com/Azure/azure-sdk-for-net/tree/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/Framing
/// </remarks>
internal static class RuleDescriptionWriter
{
    // The codes of the rule and the actions have one more digit than those of the filters. The SDKs compare them exactly.
    private const ulong RuleDescriptionCode = 0x13700000004;
    private const ulong EmptyActionCode = 0x13700000005;
    private const ulong SqlActionCode = 0x13700000006;
    private const ulong SqlFilterCode = 0x1370000006;
    private const ulong TrueFilterCode = 0x1370000007;
    private const ulong FalseFilterCode = 0x1370000008;
    private const ulong CorrelationFilterCode = 0x1370000009;

    private const int CompatibilityLevel = 20;

    /// <summary>
    /// Writes one rule. The protocol has no place for the parameters of an expression, so a rule that was created over HTTP
    /// is written without them.
    /// </summary>
    public static void Write(ref AmqpWriter writer, RuleDescription rule)
    {
        writer.WriteDescriptor(RuleDescriptionCode);
        var list = writer.BeginList();
        WriteFilter(ref writer, rule.Filter);
        if (rule.Action is { } action)
        {
            WriteExpression(ref writer, SqlActionCode, action.SqlExpression);
        }
        else
        {
            // JavaScript and .NET read the descriptor without a check, so this must not be null.
            WriteEmpty(ref writer, EmptyActionCode);
        }

        writer.WriteString(rule.Name);
        writer.WriteTimestamp(AmqpTimestamp.FromDateTime(rule.CreatedAt.UtcDateTime));
        writer.EndList(list, 4);
    }

    private static void WriteFilter(ref AmqpWriter writer, RuleFilter filter)
    {
        switch (filter)
        {
            case TrueFilter:
                WriteEmpty(ref writer, TrueFilterCode);
                break;
            case FalseFilter:
                WriteEmpty(ref writer, FalseFilterCode);
                break;
            case SqlFilter sql:
                WriteExpression(ref writer, SqlFilterCode, sql.Expression);
                break;
            case CorrelationFilter correlation:
                WriteCorrelationFilter(ref writer, correlation);
                break;
            default:
                throw new ArgumentException("The type of the filter is unknown.", nameof(filter));
        }
    }

    private static void WriteCorrelationFilter(ref AmqpWriter writer, CorrelationFilter filter)
    {
        writer.WriteDescriptor(CorrelationFilterCode);
        var list = writer.BeginList();
        writer.WriteString(filter.CorrelationId);
        writer.WriteString(filter.MessageId);
        writer.WriteString(filter.To);
        writer.WriteString(filter.ReplyTo);
        writer.WriteString(filter.Label);
        writer.WriteString(filter.SessionId);
        writer.WriteString(filter.ReplyToSessionId);
        writer.WriteString(filter.ContentType);

        // .NET iterates over the map without a null check.
        var map = writer.BeginMap();
        if (filter.Properties is { } properties)
        {
            foreach (var (name, value) in properties)
            {
                writer.WriteString(name);
                PropertyValueCodec.WriteExact(ref writer, value);
            }
        }

        writer.EndMap(map, filter.Properties?.Count ?? 0);
        writer.EndList(list, 9);
    }

    private static void WriteExpression(ref AmqpWriter writer, ulong code, string expression)
    {
        writer.WriteDescriptor(code);
        var list = writer.BeginList();
        writer.WriteString(expression);
        writer.WriteInt32(CompatibilityLevel);
        writer.EndList(list, 2);
    }

    private static void WriteEmpty(ref AmqpWriter writer, ulong code)
    {
        writer.WriteDescriptor(code);
        writer.EndList(writer.BeginList(), 0);
    }
}
