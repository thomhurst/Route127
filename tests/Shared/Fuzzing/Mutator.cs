using System.Buffers.Binary;

namespace Route127.Tests.Shared.Fuzzing;

/// <summary>Makes damaged variants of encoded AMQP. The same inputs, seed and number always give the same bytes.</summary>
internal static class Mutator
{
    /// <summary>The largest input that a mutation gives.</summary>
    public const int MaxLength = 64 * 1024;

    private static readonly ulong[] InterestingIntegers =
    [
        0, 1, 2, 0x3f, 0x40, 0x41, 0x7f, 0x80, 0xfe, 0xff, 0x100, 0x7fff, 0x8000, 0xffff, 0x1_0000, 0x1_0001,
        0x7fff_fffe, 0x7fff_ffff, 0x8000_0000, 0xffff_fffe, 0xffff_ffff, 0x1_0000_0000,
        0x7fff_ffff_ffff_ffff, 0x8000_0000_0000_0000, 0xffff_ffff_ffff_ffff,
    ];

    /// <summary>Returns one mutation of one of the inputs.</summary>
    public static byte[] Mutate(IReadOnlyList<byte[]> inputs, ulong seed, int number)
    {
        var random = FuzzRandom.ForMutation(seed, number);
        var bytes = inputs[random.Next(inputs.Count)];

        // Half of the results have a single change, so that they stay close to valid input.
        var changes = random.Next(2) == 0 ? 1 : 2 + random.Next(4);
        for (var i = 0; i < changes; i++)
        {
            bytes = Change(bytes, inputs, random);
        }

        return bytes;
    }

    private static byte[] Change(byte[] bytes, IReadOnlyList<byte[]> inputs, FuzzRandom random)
    {
        if (bytes.Length == 0)
        {
            return InsertInteger(bytes, random);
        }

        return random.Next(8) switch
        {
            0 or 1 => FlipBit(bytes, random),
            2 or 3 => ChangeSizeOrCount(bytes, random),
            4 => Remove(bytes, random),
            5 => Repeat(bytes, random),
            6 => Join(bytes, inputs[random.Next(inputs.Count)], random),
            _ => random.Next(2) == 0 ? InsertInteger(bytes, random) : OverwriteInteger(bytes, random),
        };
    }

    private static byte[] FlipBit(byte[] bytes, FuzzRandom random)
    {
        var result = bytes.ToArray();
        result[random.Next(result.Length)] ^= (byte)(1 << random.Next(8));
        return result;
    }

    /// <summary>Changes the size or count after a byte that looks like the constructor of a value with a size.</summary>
    private static byte[] ChangeSizeOrCount(byte[] bytes, FuzzRandom random)
    {
        var start = random.Next(bytes.Length);
        for (var i = 0; i < bytes.Length; i++)
        {
            var position = (start + i) % bytes.Length;
            var width = GetSizeWidth(bytes[position]);
            if (width == 0)
            {
                continue;
            }

            // From 0xc0 on, a count of the same width follows the size.
            var field = position + 1 + (bytes[position] >= 0xc0 && random.Next(2) == 0 ? width : 0);
            if (field + width > bytes.Length)
            {
                continue;
            }

            var result = bytes.ToArray();
            var span = result.AsSpan(field, width);
            var value = (ulong)ReadInteger(span);
            WriteInteger(span, random.Next(3) switch
            {
                0 => value + 1,
                1 => value - 1,
                _ => NextInteger(random),
            });
            return result;
        }

        return OverwriteInteger(bytes, random);
    }

    private static byte[] Remove(byte[] bytes, FuzzRandom random)
    {
        var (start, length) = NextRange(bytes, random);
        return Replace(bytes, start, length, [], random);
    }

    private static byte[] Repeat(byte[] bytes, FuzzRandom random)
    {
        var (start, length) = NextRange(bytes, random);

        // Usually a few copies, but sometimes enough to reach the limits for nesting and elements.
        var copies = 1 + random.Next(1 << random.Next(17));
        copies = Math.Min(copies, Math.Max(0, MaxLength - bytes.Length) / length);

        var inserted = new byte[copies * length];
        for (var i = 0; i < copies; i++)
        {
            bytes.AsSpan(start, length).CopyTo(inserted.AsSpan(i * length));
        }

        return Replace(bytes, start, 0, inserted, random);
    }

    private static byte[] Join(byte[] bytes, byte[] other, FuzzRandom random)
    {
        var position = random.Next(bytes.Length + 1);
        return random.Next(3) switch
        {
            0 => Replace(bytes, bytes.Length, 0, other, random),
            1 => Replace(bytes, position, 0, other, random),
            _ => Replace(bytes, position, bytes.Length - position, other.AsSpan(random.Next(other.Length + 1)), random),
        };
    }

    private static byte[] InsertInteger(byte[] bytes, FuzzRandom random)
    {
        var position = random.Next(bytes.Length + 1);
        Span<byte> integer = stackalloc byte[1 << random.Next(4)];
        WriteInteger(integer, NextInteger(random));
        return Replace(bytes, position, 0, integer, random);
    }

    /// <summary>
    /// Replaces a range. Half of the time this also corrects the sizes of the values around it. Without that, the decoder
    /// would refuse almost every result at its first size and never see the change.
    /// </summary>
    private static byte[] Replace(byte[] bytes, int start, int length, ReadOnlySpan<byte> replacement, FuzzRandom random)
    {
        byte[] result = [.. bytes.AsSpan(0, start), .. replacement, .. bytes.AsSpan(start + length)];
        if (random.Next(2) == 0)
        {
            for (var position = 0; position < start; position++)
            {
                var width = GetSizeWidth(bytes[position]);
                var content = position + 1 + width;
                if (width == 0 || content > start)
                {
                    continue;
                }

                var size = ReadInteger(bytes.AsSpan(position + 1, width));
                var end = content + size;
                var newSize = size + replacement.Length - length;
                if (end >= start + length && end <= bytes.Length && newSize < 1L << (8 * width))
                {
                    WriteInteger(result.AsSpan(position + 1, width), (ulong)newSize);
                }
            }
        }

        return result.Length <= MaxLength ? result : result[..MaxLength];
    }

    private static byte[] OverwriteInteger(byte[] bytes, FuzzRandom random)
    {
        var result = bytes.ToArray();
        var position = random.Next(result.Length);
        var width = Math.Min(1 << random.Next(4), result.Length - position);
        WriteInteger(result.AsSpan(position, width), NextInteger(random));
        return result;
    }

    /// <summary>Returns an integer that is often a limit in code.</summary>
    public static ulong NextInteger(FuzzRandom random) => InterestingIntegers[random.Next(InterestingIntegers.Length)];

    /// <summary>Returns a range with at least one byte. Short ranges are the most likely.</summary>
    private static (int Start, int Length) NextRange(byte[] bytes, FuzzRandom random)
    {
        var start = random.Next(bytes.Length);
        var longest = Math.Min(bytes.Length - start, 1 << random.Next(17));
        return (start, 1 + random.Next(longest));
    }

    /// <summary>
    /// Returns the number of bytes in the size after a constructor, or zero when it has none. The high digit decides it
    /// (part 1, section 1.2 of the AMQP 1.0 specification).
    /// </summary>
    private static int GetSizeWidth(byte constructor) => (constructor >> 4) switch
    {
        0xa or 0xc or 0xe => 1,
        0xb or 0xd or 0xf => 4,
        _ => 0,
    };

    private static long ReadInteger(ReadOnlySpan<byte> bytes) =>
        bytes.Length == 1 ? bytes[0] : BinaryPrimitives.ReadUInt32BigEndian(bytes);

    /// <summary>Writes the low bytes of a number in network order.</summary>
    private static void WriteInteger(Span<byte> destination, ulong value)
    {
        for (var i = destination.Length - 1; i >= 0; i--)
        {
            destination[i] = (byte)value;
            value >>= 8;
        }
    }
}
