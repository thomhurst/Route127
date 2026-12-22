namespace Route127.Amqp;

/// <summary>
/// Limits on input. A value that exceeds one is refused with <see cref="AmqpDecodeException"/>. The Python and Go
/// decoders of the Azure SDKs use the same values.
/// </summary>
public static class AmqpLimits
{
    /// <summary>How deeply lists, maps, arrays and described values can be nested.</summary>
    public const int MaxDepth = 64;

    /// <summary>The number of elements in one list, map or array. Each key and each value of a map is an element.</summary>
    public const int MaxElements = 65_536;

    /// <summary>
    /// The number of array elements without any bytes of their own in one validated value, over all nested arrays.
    /// Without it, a few bytes could claim billions of elements.
    /// </summary>
    public const int MaxZeroWidthElements = 65_536;
}
