namespace Route127.Amqp;

/// <summary>The kind of body of a message.</summary>
public enum AmqpBodyKind : byte
{
    /// <summary>The message has no body.</summary>
    None,

    /// <summary>One or more <c>data</c> sections.</summary>
    Data,

    /// <summary>One or more <c>amqp-sequence</c> sections.</summary>
    Sequence,

    /// <summary>One <c>amqp-value</c> section.</summary>
    Value,
}

/// <summary>The bytes of a section inside its message, including the descriptor.</summary>
/// <param name="Offset">The position of the first byte.</param>
/// <param name="Length">The number of bytes. Zero when the message does not have the section.</param>
public readonly record struct AmqpSectionRange(int Offset, int Length)
{
    /// <summary>Whether the message does not have the section.</summary>
    public bool IsEmpty => Length == 0;

    /// <summary>Returns the bytes of the section.</summary>
    /// <param name="message">The message that was scanned.</param>
    public ReadOnlySpan<byte> Slice(ReadOnlySpan<byte> message) => message.Slice(Offset, Length);
}

/// <summary>Where the sections of an encoded message are.</summary>
public readonly record struct AmqpMessageLayout
{
    /// <summary>The header.</summary>
    public AmqpSectionRange Header { get; init; }

    /// <summary>The delivery annotations. They are for one hop only, and no other range contains them.</summary>
    public AmqpSectionRange DeliveryAnnotations { get; init; }

    /// <summary>The message annotations.</summary>
    public AmqpSectionRange MessageAnnotations { get; init; }

    /// <summary>The properties.</summary>
    public AmqpSectionRange Properties { get; init; }

    /// <summary>The application properties.</summary>
    public AmqpSectionRange ApplicationProperties { get; init; }

    /// <summary>All sections of the body.</summary>
    public AmqpSectionRange Body { get; init; }

    /// <summary>The kind of body.</summary>
    public AmqpBodyKind BodyKind { get; init; }

    /// <summary>The footer.</summary>
    public AmqpSectionRange Footer { get; init; }

    /// <summary>
    /// Whether the sections are in the order of the specification, so that the properties, application properties, body and
    /// footer are one block. Delivery annotations at the end, where the Python SDK can put them, do not change that. When
    /// this is false, use <see cref="SectionScanner.CopyInOrder"/>.
    /// </summary>
    public bool IsInOrder { get; init; }
}
