using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Reads the map in the body of a <c>$management</c> request.</summary>
/// <remarks>
/// A null value counts as a missing one, unless a method says otherwise. Each method returns false with an error that names the
/// key when the value has the wrong type, or when it is required and missing. None of them throws.
/// </remarks>
/// <param name="map">One valid encoded map.</param>
internal readonly ref struct ManagementBody(ReadOnlySpan<byte> map)
{
    private readonly ReadOnlySpan<byte> _map = map;

    /// <summary>Finds the encoded value of a key. Returns false when it is missing or null.</summary>
    public bool TryFind(ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value) =>
        AmqpMapReader.TryFind(_map, key, out value) && new AmqpReader(value).PeekType() != AmqpType.Null;

    /// <summary>Reads a required integer of any type. A ulong above the range of a long gives <see cref="long.MaxValue"/>.</summary>
    public bool TryReadRequiredInteger(ReadOnlySpan<byte> key, out long value, out BrokerError error)
    {
        value = 0;
        if (!TryFind(key, out var encoded))
        {
            error = Missing(key);
            return false;
        }

        var isInteger = TryReadInteger(encoded, out value);
        error = isInteger ? default : WrongType(key, "an integer");
        return isInteger;
    }

    /// <summary>
    /// Reads a required timestamp as milliseconds since the Unix epoch. It can be outside the range of <see cref="DateTimeOffset"/>.
    /// </summary>
    public bool TryReadRequiredTimestamp(ReadOnlySpan<byte> key, out long milliseconds, out BrokerError error)
    {
        milliseconds = 0;
        if (!TryFind(key, out var encoded))
        {
            error = Missing(key);
            return false;
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() != AmqpType.Timestamp)
        {
            error = WrongType(key, "a timestamp");
            return false;
        }

        milliseconds = reader.ReadTimestamp();
        error = default;
        return true;
    }

    /// <summary>Reads a required string.</summary>
    public bool TryReadRequiredText(ReadOnlySpan<byte> key, [NotNullWhen(true)] out string? value, out BrokerError error)
    {
        if (TryReadText(key, out value, out error) && value is null)
        {
            error = Missing(key);
        }

        return value is not null;
    }

    /// <summary>Reads an optional string. It is null when it is missing.</summary>
    public bool TryReadText(ReadOnlySpan<byte> key, out string? value, out BrokerError error)
    {
        value = null;
        error = default;
        if (!TryFind(key, out var encoded))
        {
            return true;
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() is not (AmqpType.String or AmqpType.Symbol))
        {
            error = WrongType(key, "a string");
            return false;
        }

        value = reader.ReadString();
        return true;
    }

    /// <summary>Reads an optional boolean. It is false when it is missing.</summary>
    public bool TryReadBoolean(ReadOnlySpan<byte> key, out bool value, out BrokerError error)
    {
        value = false;
        error = default;
        if (!TryFind(key, out var encoded))
        {
            return true;
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() != AmqpType.Boolean)
        {
            error = WrongType(key, "a boolean");
            return false;
        }

        value = reader.ReadBoolean();
        return true;
    }

    /// <summary>Reads binary under a key that must be present, but can be null. Null and empty are different values.</summary>
    /// <param name="key">The key.</param>
    /// <param name="value">The bytes in the request, or empty for null.</param>
    /// <param name="isNull">Whether the value is null.</param>
    /// <param name="error">The reason when the method returns false.</param>
    public bool TryReadRequiredBinaryOrNull(
        ReadOnlySpan<byte> key, out ReadOnlySpan<byte> value, out bool isNull, out BrokerError error)
    {
        value = default;
        isNull = false;
        error = default;
        if (!AmqpMapReader.TryFind(_map, key, out var encoded))
        {
            error = Missing(key);
            return false;
        }

        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            case AmqpType.Null:
                isNull = true;
                return true;
            case AmqpType.Binary:
                value = reader.ReadBinary();
                return true;
            default:
                error = WrongType(key, "binary or null");
                return false;
        }
    }

    /// <summary>Reads a required array of uuid with at least one element.</summary>
    public bool TryReadGuids(ReadOnlySpan<byte> key, [NotNullWhen(true)] out Guid[]? values, out BrokerError error)
    {
        values = null;
        if (!TryReadArray(key, AmqpType.Uuid, "an array of uuid", out var elements, out var count, out error))
        {
            return false;
        }

        values = new Guid[count];
        for (var i = 0; i < count; i++)
        {
            values[i] = elements.ReadGuid();
        }

        return true;
    }

    /// <summary>Reads a required array of long with at least one element.</summary>
    /// <param name="key">The key.</param>
    /// <param name="maxCount">The largest number of elements. More are refused before memory is reserved for them.</param>
    /// <param name="values">The elements in their order.</param>
    /// <param name="error">The reason when the method returns false.</param>
    public bool TryReadLongs(ReadOnlySpan<byte> key, int maxCount, [NotNullWhen(true)] out long[]? values, out BrokerError error)
    {
        values = null;
        if (!TryReadArray(key, AmqpType.Long, "an array of long", out var elements, out var count, out error))
        {
            return false;
        }

        if (count > maxCount)
        {
            error = new BrokerError(
                BrokerErrorCode.ArgumentOutOfRange,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The array '{Encoding.UTF8.GetString(key)}' has {count} elements, but can have at most {maxCount}."));
            return false;
        }

        values = new long[count];
        for (var i = 0; i < count; i++)
        {
            values[i] = elements.ReadInt64();
        }

        return true;
    }

    /// <summary>Reads an integer of any type. A ulong above the range of a long gives <see cref="long.MaxValue"/>.</summary>
    /// <param name="encoded">One valid encoded value.</param>
    /// <param name="value">The integer.</param>
    /// <returns>False when the value is not an integer.</returns>
    public static bool TryReadInteger(ReadOnlySpan<byte> encoded, out long value)
    {
        var reader = new AmqpReader(encoded);
        switch (reader.PeekType())
        {
            case AmqpType.ULong:
                value = (long)Math.Min(reader.ReadUInt64(), long.MaxValue);
                return true;
            case AmqpType.UByte or AmqpType.UShort or AmqpType.UInt or AmqpType.Byte or AmqpType.Short or AmqpType.Int or AmqpType.Long:
                value = reader.ReadInt64();
                return true;
            default:
                value = 0;
                return false;
        }
    }

    /// <summary>Opens a required array that has at least one element. All elements share one type.</summary>
    private bool TryReadArray(
        ReadOnlySpan<byte> key, AmqpType elementType, string expected, out AmqpReader elements, out int count, out BrokerError error)
    {
        elements = default;
        count = 0;
        if (!TryFind(key, out var encoded))
        {
            error = Missing(key);
            return false;
        }

        var reader = new AmqpReader(encoded);
        if (reader.PeekType() != AmqpType.Array)
        {
            error = WrongType(key, expected);
            return false;
        }

        elements = reader.ReadArray(out count);
        if (count == 0)
        {
            error = Invalid($"The array '{Encoding.UTF8.GetString(key)}' is empty.");
            return false;
        }

        error = elements.PeekType() == elementType ? default : WrongType(key, expected);
        return error.IsSuccess;
    }

    private static BrokerError Missing(ReadOnlySpan<byte> key) => Invalid($"The key '{Encoding.UTF8.GetString(key)}' is missing.");

    private static BrokerError WrongType(ReadOnlySpan<byte> key, string expected) =>
        Invalid($"The value of '{Encoding.UTF8.GetString(key)}' is not {expected}.");

    private static BrokerError Invalid(string detail) => new(BrokerErrorCode.InvalidArgument, detail);
}
