using System.Buffers;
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
    public static bool Matches(ReadOnlySpan<byte> encodedKey, string name)
    {
        // A UTF-16 code unit takes one to three bytes in UTF-8.
        if (!TryReadText(encodedKey, out var key) || key.Length < name.Length || key.Length > 3L * name.Length)
        {
            return false;
        }

        if (Ascii.IsValid(key))
        {
            return Ascii.EqualsIgnoreCase(key, name);
        }

        var buffer = key.Length <= MaxStackLength ? stackalloc char[MaxStackLength] : new char[key.Length];
        ReadOnlySpan<char> text = buffer[..Encoding.UTF8.GetChars(key, buffer)];
        return text.Equals(name, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Whether two names are the same, without regard to case.</summary>
    public static bool Matches(string first, string second) => first.Equals(second, StringComparison.OrdinalIgnoreCase);

    /// <summary>Whether two encoded keys are the same name, without regard to case. A key that is not text never matches.</summary>
    public static bool AreSame(ReadOnlySpan<byte> first, ReadOnlySpan<byte> second) =>
        TryReadText(first, out var name) && Matches(second, Encoding.UTF8.GetString(name));

    /// <summary>Gets a hash code that is equal for names that differ only in case.</summary>
    /// <returns>False when the key is not text.</returns>
    public static bool TryGetHashCode(ReadOnlySpan<byte> encodedKey, out int hashCode)
    {
        if (!TryReadText(encodedKey, out var key))
        {
            hashCode = 0;
            return false;
        }

        var rented = key.Length <= MaxStackLength ? null : ArrayPool<char>.Shared.Rent(key.Length);
        var buffer = rented ?? stackalloc char[MaxStackLength];
        hashCode = string.GetHashCode(buffer[..Encoding.UTF8.GetChars(key, buffer)], StringComparison.OrdinalIgnoreCase);
        if (rented is not null)
        {
            ArrayPool<char>.Shared.Return(rented);
        }

        return true;
    }

    private static bool TryReadText(ReadOnlySpan<byte> encodedKey, out ReadOnlySpan<byte> text)
    {
        var reader = new AmqpReader(encodedKey);
        var isText = reader.PeekType() is AmqpType.String or AmqpType.Symbol;
        text = isText ? reader.ReadUtf8() : default;
        return isText;
    }
}
