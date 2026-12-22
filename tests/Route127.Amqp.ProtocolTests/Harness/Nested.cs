using System.Buffers.Binary;

namespace Route127.Amqp.ProtocolTests;

/// <summary>Values that contain themselves many times, written as literal bytes.</summary>
internal static class Nested
{
    /// <summary>A list, map or array with one element, which is the next level. The innermost element is null.</summary>
    public static byte[] Build(string kind, int levels) => kind switch
    {
        "list" => Build(levels, code: 0xd0, count: 1, key: []),
        "map" => Build(levels, code: 0xd1, count: 2, key: [0x40]),
        "array" => BuildArray(levels),
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    private static byte[] Build(int levels, byte code, int count, ReadOnlySpan<byte> key)
    {
        var levelSize = 9 + key.Length;
        var value = new byte[(levels * levelSize) + 1];
        for (var level = 0; level < levels; level++)
        {
            var bytes = value.AsSpan(level * levelSize);
            bytes[0] = code;
            BinaryPrimitives.WriteInt32BigEndian(bytes[1..], bytes.Length - 5);
            BinaryPrimitives.WriteInt32BigEndian(bytes[5..], count);
            key.CopyTo(bytes[9..]);
        }

        value[^1] = 0x40;
        return value;
    }

    // The constructor of the elements is that of the next array, so only the first array has one of its own.
    private static byte[] BuildArray(int levels)
    {
        var value = new byte[(levels * 9) + 1];
        value[0] = 0xf0;
        for (var level = 0; level < levels; level++)
        {
            var bytes = value.AsSpan(1 + (level * 9));
            BinaryPrimitives.WriteInt32BigEndian(bytes, bytes.Length - 4);
            BinaryPrimitives.WriteInt32BigEndian(bytes[4..], 1);
            bytes[8] = level == levels - 1 ? (byte)0x40 : (byte)0xf0;
        }

        return value;
    }
}
