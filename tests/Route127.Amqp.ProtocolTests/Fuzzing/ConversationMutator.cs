using System.Buffers.Binary;
using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.ProtocolTests.Fuzzing;

/// <summary>
/// Makes damaged variants of everything that a client sends in one connection. The same inputs, seed and number always give the
/// same bytes.
/// </summary>
/// <remarks>
/// <see cref="Mutator"/> does not know frames. When it changes a length, the engine loses the position of the next frame and
/// closes the connection. So most mutations here change single frames, with a correct size, or their order.
/// </remarks>
internal static class ConversationMutator
{
    private const int HeaderSize = 8;

    public static byte[] Mutate(IReadOnlyList<byte[]> inputs, ulong seed, int number)
    {
        // Another seed than that of Mutator, which gets the same number.
        var random = FuzzRandom.ForMutation(~seed, number);
        if (random.Next(4) == 0)
        {
            return Mutator.Mutate(inputs, seed, number);
        }

        var parts = Split(inputs[random.Next(inputs.Count)]);
        if (parts.Count == 0)
        {
            return Mutator.Mutate(inputs, seed, number);
        }

        var changes = random.Next(2) == 0 ? 1 : 2 + random.Next(4);
        for (var i = 0; i < changes; i++)
        {
            Change(parts, inputs, random);
        }

        byte[] result = [.. parts.SelectMany(part => part)];
        return result.Length <= Mutator.MaxLength ? result : result[..Mutator.MaxLength];
    }

    /// <summary>Returns the protocol headers and frames of a conversation. What follows the last complete one is one part.</summary>
    public static List<byte[]> Split(byte[] conversation)
    {
        var parts = new List<byte[]>();
        for (var position = 0; position < conversation.Length;)
        {
            var rest = conversation.AsSpan(position);
            var length = rest.StartsWith("AMQP"u8) ? HeaderSize
                : rest.Length >= HeaderSize ? BinaryPrimitives.ReadUInt32BigEndian(rest)
                : 0;
            if (length < HeaderSize || length > rest.Length)
            {
                length = (uint)rest.Length;
            }

            parts.Add(rest[..(int)length].ToArray());
            position += (int)length;
        }

        return parts;
    }

    private static void Change(List<byte[]> parts, IReadOnlyList<byte[]> inputs, FuzzRandom random)
    {
        var index = random.Next(parts.Count);
        var part = parts[index];
        switch (random.Next(12))
        {
            case 0 when parts.Count > 1:
                parts.RemoveAt(index);
                break;
            case 1:
                // Usually a few copies, but sometimes enough to reach the limits for sessions, links and deliveries.
                var copies = 1 + random.Next(1 << random.Next(13));
                copies = Math.Min(copies, Mutator.MaxLength / part.Length);
                parts.InsertRange(index, random.Next(2) == 0 ? Enumerable.Repeat(part, copies) : RepeatOnOtherChannels(part, copies));
                break;
            case 2:
                var other = random.Next(parts.Count);
                (parts[index], parts[other]) = (parts[other], parts[index]);
                break;
            case 3:
                var source = Split(inputs[random.Next(inputs.Count)]);
                if (source.Count > 0)
                {
                    parts.Insert(index, source[random.Next(source.Count)]);
                }

                break;
            case 4 when part.Length >= HeaderSize:
                // The data offset, the type or the channel.
                var changed = part.ToArray();
                changed[4 + random.Next(4)] = (byte)(random.Next(2) == 0 ? random.Next(4) : random.Next(256));
                parts[index] = changed;
                break;
            case 5 or 6 or 7:
                parts[index] = ChangeField(part, random);
                break;
            default:
                parts[index] = ChangeBody(part, random);
                break;
        }
    }

    /// <summary>Returns copies of a frame on the channels after its own, because most frames are valid only once on a channel.</summary>
    private static IEnumerable<byte[]> RepeatOnOtherChannels(byte[] part, int copies)
    {
        if (part.Length < HeaderSize || part.AsSpan().StartsWith("AMQP"u8))
        {
            return Enumerable.Repeat(part, copies);
        }

        var channel = BinaryPrimitives.ReadUInt16BigEndian(part.AsSpan(6));
        return Enumerable.Range(1, copies).Select(i =>
        {
            var copy = part.ToArray();
            BinaryPrimitives.WriteUInt16BigEndian(copy.AsSpan(6), unchecked((ushort)(channel + i)));
            return copy;
        });
    }

    /// <summary>
    /// Replaces a null or an unsigned integer in a performative with another integer, and corrects the sizes around it. Fields
    /// such as windows, handles, ids and credit are seldom changed otherwise, because the SDKs write most of them in one byte.
    /// </summary>
    private static byte[] ChangeField(byte[] part, FuzzRandom random)
    {
        // The frame header, a descriptor of three bytes, and a list with its size and count.
        const int list = HeaderSize + 3;
        if (part.Length <= list || part.AsSpan().StartsWith("AMQP"u8) || part[list] is not (0xc0 or 0xd0))
        {
            return part;
        }

        var width = part[list] == 0xc0 ? 1 : 4;
        var fields = list + 1 + (2 * width);
        var start = random.Next(part.Length);
        for (var i = 0; i < part.Length; i++)
        {
            var position = (start + i) % part.Length;
            var length = position < fields ? 0 : part[position] switch
            {
                0x40 or 0x43 => 1,
                0x52 => 2,
                0x70 => 5,
                _ => 0,
            };
            if (length == 0 || position + length > part.Length)
            {
                continue;
            }

            // The size of a short list has one byte. A longer list would need another encoding.
            if (width == 1 && part[list + 1] + 5 - length > byte.MaxValue)
            {
                continue;
            }

            var value = new byte[5];
            value[0] = 0x70;
            BinaryPrimitives.WriteUInt32BigEndian(value.AsSpan(1), unchecked((uint)Mutator.NextInteger(random)));
            byte[] frame = [.. part.AsSpan(0, position), .. value, .. part.AsSpan(position + length)];
            BinaryPrimitives.WriteInt32BigEndian(frame, frame.Length);
            var size = frame.AsSpan(list + 1, width);
            if (width == 1)
            {
                size[0] = (byte)(size[0] + value.Length - length);
            }
            else
            {
                BinaryPrimitives.WriteInt32BigEndian(size, BinaryPrimitives.ReadInt32BigEndian(size) + value.Length - length);
            }

            return frame;
        }

        return part;
    }

    private static byte[] ChangeBody(byte[] part, FuzzRandom random)
    {
        if (part.Length <= HeaderSize || part.AsSpan().StartsWith("AMQP"u8))
        {
            return part;
        }

        var body = Mutator.Mutate([part[HeaderSize..]], random.NextUInt64(), 0);
        byte[] frame = [.. part.AsSpan(0, HeaderSize), .. body];
        BinaryPrimitives.WriteInt32BigEndian(frame, frame.Length);
        return frame;
    }
}
