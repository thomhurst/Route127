using System.Text;
using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>Compares the names of application properties without regard to case.</summary>
internal static class PropertyName
{
    private const int MaxStackLength = 256;

    /// <summary>Whether an encoded key and a name are the same, without regard to case.</summary>
    /// <param name="encodedKey">The encoded key. A key that is not text never matches.</param>
    /// <param name="name">The name.</param>
    /// <param name="isExact">Whether the case is the same too.</param>
    public static bool Matches(ReadOnlySpan<byte> encodedKey, string name, out bool isExact)
    {
        isExact = false;
        var reader = new AmqpReader(encodedKey);
        if (reader.PeekType() is not (AmqpType.String or AmqpType.Symbol))
        {
            return false;
        }

        // A UTF-16 code unit takes one to three bytes in UTF-8.
        var key = reader.ReadUtf8();
        if (key.Length < name.Length || key.Length > 3L * name.Length)
        {
            return false;
        }

        if (Ascii.IsValid(key))
        {
            isExact = Ascii.Equals(key, name);
            return isExact || Ascii.EqualsIgnoreCase(key, name);
        }

        var buffer = key.Length <= MaxStackLength ? stackalloc char[MaxStackLength] : new char[key.Length];
        ReadOnlySpan<char> text = buffer[..Encoding.UTF8.GetChars(key, buffer)];
        return Matches(text, name, out isExact);
    }

    /// <summary>Whether two names are the same, without regard to case.</summary>
    public static bool Matches(ReadOnlySpan<char> first, string second, out bool isExact)
    {
        isExact = first.SequenceEqual(second);
        return isExact || first.Equals(second, StringComparison.OrdinalIgnoreCase);
    }
}
