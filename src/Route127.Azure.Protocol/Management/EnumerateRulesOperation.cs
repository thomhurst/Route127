using System.Buffers;
using System.Globalization;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Rules;

namespace Route127.Azure.Protocol.Management;

/// <summary>Lists the rules of a subscription by name, one page at a time.</summary>
internal sealed class EnumerateRulesOperation(INamespaceManager namespaceManager) : IManagementOperation
{
    /// <summary>
    /// The largest size in bytes of the map in a reply. Our own choice. It has room for the 100 rules that .NET asks for, even
    /// if each has the largest values that the broker accepts, which are 64 KB. The limit of the client counts when it is lower.
    /// </summary>
    internal const int MaxReplySize = 16 * 1024 * 1024;

    /// <inheritdoc/>
    public string Name => "com.microsoft:enumerate-rules";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(List(in request));

    private ManagementResult List(scoped in ManagementRequest request)
    {
        var body = request.Body;
        if (!SubscriptionName.TryGet(request.Entity, out var subscription, out var error)
            || !TryReadCount(in body, "skip"u8, out var skip, out error)
            || !TryReadCount(in body, "top"u8, out var top, out error))
        {
            return error;
        }

        // The broker returns only rules that exist, so a large number does not reserve memory.
        var rules = namespaceManager.ListRules(subscription.Topic, subscription.Subscription, skip, top);
        if (rules.Count == 0)
        {
            return ManagementResult.NothingFound;
        }

        // Encoded now, because the status depends on the size. A shorter page is not an option: clients take it for the last one.
        if (!TryEncode(rules, Math.Min(MaxReplySize, request.MaxBodySize), out var encoded))
        {
            return new BrokerError(
                BrokerErrorCode.MessageSizeExceeded,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The rules do not fit into one reply of at most {Math.Min(MaxReplySize, request.MaxReplySize)} bytes. Ask for fewer rules with 'top'."));
        }

        return ManagementResult.Ok((ref writer) => writer.WriteEncoded(encoded.Span));
    }

    private static bool TryReadCount(in ManagementBody body, ReadOnlySpan<byte> key, out int count, out BrokerError error)
    {
        count = 0;
        if (!body.TryReadRequiredInteger(key, out var value, out error))
        {
            return false;
        }

        if (value < 0)
        {
            error = new BrokerError(
                BrokerErrorCode.ArgumentOutOfRange, $"The value of '{Encoding.UTF8.GetString(key)}' must not be negative.");
            return false;
        }

        count = (int)Math.Min(value, int.MaxValue);
        return true;
    }

    /// <summary>Encodes the map of the reply. Returns false when it would be too large.</summary>
    private static bool TryEncode(IReadOnlyList<RuleDescription> rules, long maxSize, out ReadOnlyMemory<byte> encoded)
    {
        encoded = default;
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        try
        {
            var map = writer.BeginMap();
            writer.WriteString("rules"u8);
            var list = writer.BeginList();
            foreach (var rule in rules)
            {
                var entry = writer.BeginMap();
                writer.WriteString("rule-description"u8);
                RuleDescriptionWriter.Write(ref writer, rule);
                writer.EndMap(entry, 1);
                if (writer.BytesWritten > maxSize)
                {
                    return false;
                }
            }

            writer.EndList(list, rules.Count);
            writer.EndMap(map, 1);

            // The list and the map grow when they end.
            if (writer.BytesWritten > maxSize)
            {
                return false;
            }

            writer.Flush();
        }
        finally
        {
            writer.Dispose();
        }

        encoded = output.WrittenMemory;
        return true;
    }
}
