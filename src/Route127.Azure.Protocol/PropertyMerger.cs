using System.Buffers;
using System.Text;
using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>Merges the application properties of a message whose names differ only in case.</summary>
/// <remarks>
/// The first name stays, with the last value. Microsoft says that Azure does this:
/// https://github.com/Azure/azure-service-bus-emulator-installer/issues/95
/// </remarks>
internal static class PropertyMerger
{
    /// <summary>The most names to compare with each other. More are compared by their hash codes.</summary>
    internal const int MaxCompared = 16;

    /// <summary>The format code and the length before the text of a short string.</summary>
    private const int ShortStringPrefix = 2;

    /// <summary>Returns the section with one property for each name. This is the original section when there is nothing to merge.</summary>
    /// <param name="section">The section, which must be valid. It can be absent.</param>
    /// <param name="count">The number of properties in it.</param>
    public static ReadOnlySpan<byte> Merge(ReadOnlySpan<byte> section, int count) =>
        count < 2 || (count <= MaxCompared && HasOnlyDistinctAsciiNames(section)) ? section : MergeByHash(section, count);

    /// <summary>
    /// Whether all names are short ASCII strings that are different. This is so for most messages, so it is quick and allocates
    /// nothing.
    /// </summary>
    private static bool HasOnlyDistinctAsciiNames(ReadOnlySpan<byte> section)
    {
        // Each name sets one of 64 bits, by its length and last character. Only names with the same bit can be equal.
        var seen = 0UL;
        var properties = new AmqpMapReader(section);
        for (var i = 0; properties.MoveNext(); i++)
        {
            var key = properties.Key;
            if (key[0] != FormatCode.String8 || !Ascii.IsValid(key[ShortStringPrefix..]))
            {
                return false;
            }

            // The bit 0x20 is the difference between an upper-case and a lower-case letter. The shift uses the lowest six bits.
            var bit = 1UL << ((key.Length * 7) + (key[^1] | 0x20));
            if ((seen & bit) != 0 && IsAmongFirst(section, i, key))
            {
                return false;
            }

            seen |= bit;
        }

        return true;
    }

    /// <summary>Whether one of the first names, which are all short ASCII strings, is the same as another one.</summary>
    private static bool IsAmongFirst(ReadOnlySpan<byte> section, int count, ReadOnlySpan<byte> key)
    {
        var properties = new AmqpMapReader(section);
        for (var i = 0; i < count && properties.MoveNext(); i++)
        {
            if (Ascii.EqualsIgnoreCase(properties.Key[ShortStringPrefix..], key[ShortStringPrefix..]))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Merges any number of properties, in a time that does not grow with the square of the number.</summary>
    private static ReadOnlySpan<byte> MergeByHash(ReadOnlySpan<byte> section, int count)
    {
        var pairs = ArrayPool<Pair>.Shared.Rent(count);
        var names = ArrayPool<ulong>.Shared.Rent(count);
        try
        {
            var nameCount = Read(section, pairs, names);

            // Puts equal names next to each other, in the order of the message.
            var sorted = names.AsSpan(0, nameCount);
            sorted.Sort();

            var kept = count - FindRepeated(section, pairs, sorted);
            return kept == count ? section : Write(section, pairs.AsSpan(0, count), kept);
        }
        finally
        {
            ArrayPool<Pair>.Shared.Return(pairs);
            ArrayPool<ulong>.Shared.Return(names);
        }
    }

    /// <summary>Finds the pairs. Each name becomes its hash code, followed by the index of its pair. A key that is not text has none.</summary>
    private static int Read(ReadOnlySpan<byte> section, Span<Pair> pairs, Span<ulong> names)
    {
        var index = 0;
        var nameCount = 0;
        var properties = new AmqpMapReader(section);
        while (properties.MoveNext())
        {
            section.Overlaps(properties.Key, out var key);
            var value = key + properties.Key.Length;
            pairs[index] = new Pair(key, value, value + properties.Value.Length, ValueFrom: index);
            if (PropertyName.TryGetHashCode(properties.Key, out var hashCode))
            {
                names[nameCount++] = ((ulong)(uint)hashCode << 32) | (uint)index;
            }

            index++;
        }

        return nameCount;
    }

    /// <summary>Gives the first pair of each name the last value, and marks the others.</summary>
    /// <returns>The number of marked pairs.</returns>
    private static int FindRepeated(ReadOnlySpan<byte> section, Span<Pair> pairs, ReadOnlySpan<ulong> names)
    {
        var repeated = 0;
        for (var i = 0; i < names.Length; i++)
        {
            ref var first = ref pairs[(int)(uint)names[i]];
            if (first.ValueFrom < 0)
            {
                continue;
            }

            // Different names rarely have the same hash code.
            for (var j = i + 1; j < names.Length && names[j] >> 32 == names[i] >> 32; j++)
            {
                var index = (int)(uint)names[j];
                ref var other = ref pairs[index];
                if (other.ValueFrom >= 0 && PropertyName.AreSame(section[first.Key..first.Value], section[other.Key..other.Value]))
                {
                    first = first with { ValueFrom = index };
                    other = other with { ValueFrom = -1 };
                    repeated++;
                }
            }
        }

        return repeated;
    }

    private static ReadOnlySpan<byte> Write(ReadOnlySpan<byte> section, ReadOnlySpan<Pair> pairs, int kept)
    {
        // The result is always shorter.
        var buffer = new byte[section.Length];
        var writer = new AmqpWriter(buffer);
        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var map = writer.BeginMap();
        foreach (ref readonly var pair in pairs)
        {
            if (pair.ValueFrom >= 0)
            {
                ref readonly var last = ref pairs[pair.ValueFrom];
                writer.WriteEncoded(section[pair.Key..pair.Value]);
                writer.WriteEncoded(section[last.Value..last.End]);
            }
        }

        writer.EndMap(map, kept);
        return buffer.AsSpan(0, (int)writer.BytesWritten);
    }

    /// <summary>One property.</summary>
    /// <param name="Key">The position of the key in the section. The value follows it.</param>
    /// <param name="Value">The position of the value.</param>
    /// <param name="End">The position after the value.</param>
    /// <param name="ValueFrom">The index of the pair that has the value for this name, or -1 when an earlier pair has the name.</param>
    private readonly record struct Pair(int Key, int Value, int End, int ValueFrom);
}
