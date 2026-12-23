using System.Text;
using Route127.Amqp;

namespace Route127.Azure.Protocol.Sessions;

/// <summary>The session that a receiver asks for, and the form in which its client wrote that.</summary>
/// <remarks>
/// .NET, Java, Python and JavaScript send a plain value and accept nothing else in the reply. Go sends a described value, and
/// fails when the reply has a plain one.
/// https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/session_receiver.go#L104-L151
/// </remarks>
internal readonly struct SessionFilter
{
    // The Go code above sends this number.
    private const ulong DescriptorCode = 0x137000000C;

    // The start of a described value with its descriptor, or null for a plain value.
    private readonly byte[]? _descriptor;

    private SessionFilter(string? sessionId, byte[]? descriptor)
    {
        SessionId = sessionId;
        _descriptor = descriptor;
    }

    /// <summary>The key of the filter. As a symbol, it can also describe the value.</summary>
    public static ReadOnlySpan<byte> Key => "com.microsoft:session-filter"u8;

    /// <summary>The session, or null for the next available one. An empty string is the id of a session.</summary>
    public string? SessionId { get; }

    /// <summary>Reads the encoded value of the filter.</summary>
    /// <returns>False when the value is neither a string nor null, or has an unknown descriptor.</returns>
    /// <exception cref="AmqpDecodeException">The value is not valid AMQP.</exception>
    public static bool TryRead(ReadOnlySpan<byte> value, out SessionFilter filter)
    {
        filter = default;
        var reader = new AmqpReader(value);
        byte[]? descriptor = null;
        if (reader.PeekType() == AmqpType.Described)
        {
            var found = reader.ReadDescriptor();
            if (found.Code != DescriptorCode && !found.Symbol.SequenceEqual(Key))
            {
                return false;
            }

            descriptor = value[..reader.Consumed].ToArray();
        }

        string? sessionId = null;
        if (!reader.TryReadNull())
        {
            if (reader.PeekType() != AmqpType.String)
            {
                return false;
            }

            sessionId = reader.ReadString();
        }

        filter = new SessionFilter(sessionId, descriptor);
        return true;
    }

    /// <summary>Encodes the filters of the reply: this one, in the form of the client, with the session that it got.</summary>
    public ReadOnlyMemory<byte> EncodeReply(string sessionId)
    {
        // The prefixes of the map, the key and the id have less than 32 bytes together.
        var buffer = new byte[32 + Key.Length + (_descriptor?.Length ?? 0) + Encoding.UTF8.GetByteCount(sessionId)];
        var writer = new AmqpWriter(buffer);
        var map = writer.BeginMap();
        writer.WriteSymbol(Key);
        writer.WriteEncoded(_descriptor);
        writer.WriteString(sessionId.AsSpan());
        writer.EndMap(map, 1);

        return buffer.AsMemory(0, (int)writer.BytesWritten);
    }
}
