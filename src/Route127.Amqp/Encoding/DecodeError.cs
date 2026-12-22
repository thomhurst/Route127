namespace Route127.Amqp;

/// <summary>Creates the exceptions, so that the reasons are consistent and the callers stay small.</summary>
internal static class DecodeError
{
    public static AmqpDecodeException Truncated() => new("The value is truncated.");

    public static AmqpDecodeException UnknownConstructor() => new("Unknown type constructor.");

    public static AmqpDecodeException UnexpectedType(string expected) => new($"Expected {expected}.");

    public static AmqpDecodeException OutOfRange(string type) => new($"The number does not fit into {type}.");

    public static AmqpDecodeException SizeTooLarge() => new("A size is larger than the remaining bytes.");

    public static AmqpDecodeException CountTooLarge() => new("A count is larger than the remaining bytes allow.");

    public static AmqpDecodeException TooManyElements() => new("A list, map or array has too many elements.");

    public static AmqpDecodeException TooManyZeroWidthElements() => new("The value has too many elements without bytes.");

    public static AmqpDecodeException SizeMismatch() => new("The elements do not fill the size of their container.");

    public static AmqpDecodeException OddMapCount() => new("A map has a key without a value.");

    public static AmqpDecodeException TooDeep() => new("The value is nested too deeply.");

    public static AmqpDecodeException NoMoreElements() => new("The container has no more elements.");

    public static AmqpDecodeException TrailingBytes() => new("Unexpected bytes after the value.");

    public static AmqpDecodeException InvalidBoolean() => new("A boolean is neither 0 nor 1.");

    public static AmqpDecodeException InvalidChar() => new("A char is not a Unicode scalar value.");

    public static AmqpDecodeException InvalidUtf8() => new("A string is not valid UTF-8.");

    public static AmqpDecodeException InvalidSymbol() => new("A symbol is not ASCII.");

    public static AmqpDecodeException UnexpectedDescriptor() => new("Unexpected descriptor.");

    public static AmqpDecodeException TooManyFields() => new("A composite type has too many fields.");

    public static AmqpDecodeException MissingField() => new("A mandatory field is missing.");

    public static AmqpDecodeException InvalidField() => new("A field has a value that is not allowed.");
}
