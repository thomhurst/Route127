using System.Buffers;
using System.Buffers.Binary;

namespace Route127.Amqp.Tests;

/// <summary>Helpers for encoded values in hexadecimal.</summary>
public static class Wire
{
    public delegate void WriteAction(ref AmqpWriter writer);

    public delegate void ReadAction(ref AmqpReader reader);

    public static byte[] Bytes(string hex) => Convert.FromHexString(hex.Replace(" ", "", StringComparison.Ordinal));

    public static string Hex(ReadOnlySpan<byte> bytes) =>
        string.Join(' ', Convert.ToHexStringLower(bytes).Chunk(2).Select(pair => new string(pair)));

    /// <summary>Writes into a span and returns the result in hexadecimal.</summary>
    public static string Write(WriteAction write)
    {
        // A new array of this size would go to the large object heap. Tests that write often would then cause full collections.
        var buffer = ArrayPool<byte>.Shared.Rent(256 * 1024);
        try
        {
            var writer = new AmqpWriter(buffer);
            write(ref writer);
            return Hex(buffer.AsSpan(0, (int)writer.BytesWritten));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Runs a read over a whole buffer and returns the reason of the decode error, or null when there is none.</summary>
    /// <remarks>Every other exception escapes and fails the test.</remarks>
    public static string? GetError(byte[] bytes, ReadAction read)
    {
        try
        {
            var reader = new AmqpReader(bytes);
            read(ref reader);
            reader.EnsureEnd();
            return null;
        }
        catch (AmqpDecodeException exception)
        {
            return exception.Message;
        }
    }

    /// <summary>Returns the reason why the bytes are not one valid value, or null.</summary>
    public static string? Validate(byte[] bytes) =>
        GetError(bytes, static (ref AmqpReader reader) => reader.ReadValidatedValue());

    /// <summary>Reads any value into objects. Only for tests, because it boxes.</summary>
    public static object? ReadObject(ref AmqpReader reader)
    {
        switch (reader.PeekType())
        {
            case AmqpType.Null:
                reader.TryReadNull();
                return null;
            case AmqpType.Boolean:
                return reader.ReadBoolean();
            case AmqpType.UByte:
                return reader.ReadByte();
            case AmqpType.UShort:
                return reader.ReadUInt16();
            case AmqpType.UInt:
                return reader.ReadUInt32();
            case AmqpType.ULong:
                return reader.ReadUInt64();
            case AmqpType.Byte:
                return (sbyte)reader.ReadInt32();
            case AmqpType.Short:
                return (short)reader.ReadInt32();
            case AmqpType.Int:
                return reader.ReadInt32();
            case AmqpType.Long:
                return reader.ReadInt64();
            case AmqpType.Float:
                return reader.ReadSingle();
            case AmqpType.Double:
                return reader.ReadDouble();
            case AmqpType.Decimal32 or AmqpType.Decimal64 or AmqpType.Decimal128:
                return Hex(reader.ReadDecimal());
            case AmqpType.Char:
                return reader.ReadChar();
            case AmqpType.Timestamp:
                return AmqpTimestamp.ToDateTime(reader.ReadTimestamp());
            case AmqpType.Uuid:
                return reader.ReadGuid();
            case AmqpType.Binary:
                return Hex(reader.ReadBinary());
            case AmqpType.String or AmqpType.Symbol:
                return reader.ReadString();
            case AmqpType.List:
                return ReadAll(reader.ReadList(out _));
            case AmqpType.Map:
                return ReadAll(reader.ReadMap(out _));
            case AmqpType.Array:
                return ReadAll(reader.ReadArray(out _));
            default:
                var code = reader.ReadDescriptor().Code;
                return (code, ReadObject(ref reader));
        }
    }

    /// <summary>Nests a null in containers.</summary>
    public static byte[] Nest(string kind, int levels)
    {
        // Every level puts bytes before the value inside it. Collecting them from the inside out takes linear time.
        var prefixes = new List<byte[]>();
        var length = 1;
        for (var i = 0; i < levels; i++)
        {
            byte[] prefix = (kind == "mixed" ? (i % 3) switch { 0 => "list", 1 => "map", _ => "described" } : kind) switch
            {
                "list" => Container(0xd0, 1, []),
                "map" => Container(0xd1, 2, [0x40]),
                "described" => [0x00, 0x53, 0x01],
                "descriptor" => [0x00],

                // The first byte of an inner array is the constructor of the elements of the array around it.
                "array" => Container(0xf0, 1, []),
                _ => throw new ArgumentOutOfRangeException(nameof(kind)),
            };
            if (prefix.Length > 3)
            {
                // The size covers the count and everything after it.
                BinaryPrimitives.WriteInt32BigEndian(prefix.AsSpan(1), prefix.Length - 5 + length);
            }

            prefixes.Add(prefix);
            length += prefix.Length;
        }

        prefixes.Reverse();
        var values = Enumerable.Repeat((byte)0x40, kind == "descriptor" ? levels + 1 : 1);
        return [.. prefixes.SelectMany(prefix => prefix), .. values];
    }

    /// <summary>Builds a list, map or array with sizes of four bytes.</summary>
    public static byte[] Container(byte code, uint count, ReadOnlySpan<byte> body)
    {
        var result = new byte[9 + body.Length];
        result[0] = code;
        BinaryPrimitives.WriteInt32BigEndian(result.AsSpan(1), body.Length + 4);
        BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(5), count);
        body.CopyTo(result.AsSpan(9));
        return result;
    }

    private static object?[] ReadAll(AmqpReader reader)
    {
        var values = new List<object?>();
        while (!reader.AtEnd)
        {
            values.Add(ReadObject(ref reader));
        }

        return [.. values];
    }
}
