using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>The kinds of reasons for which a transfer gives no messages.</summary>
internal enum MessageDecodeErrorKind : byte
{
    /// <summary>No error.</summary>
    None,

    /// <summary>The bytes are not a valid AMQP message.</summary>
    InvalidAmqp,

    /// <summary>The envelope of a batch has no data section, so there is no message.</summary>
    EmptyBatch,

    /// <summary>The message is valid AMQP, but breaks a rule of Service Bus, such as the length of an identifier.</summary>
    Refused,
}

/// <summary>Why a message or a batch cannot be decoded. The default value is success.</summary>
/// <param name="Kind">The kind of reason.</param>
/// <param name="Code">The broker error for the client.</param>
/// <param name="Text">The reason for people. Contains no values from the message.</param>
internal readonly record struct MessageDecodeError(MessageDecodeErrorKind Kind, BrokerErrorCode Code, string Text)
{
    /// <summary>Whether there is no error.</summary>
    public bool IsSuccess => Kind == MessageDecodeErrorKind.None;

    public static MessageDecodeError InvalidAmqp(string text) =>
        new(MessageDecodeErrorKind.InvalidAmqp, BrokerErrorCode.InvalidArgument, $"The message is not valid AMQP. {text}");

    public static MessageDecodeError EmptyBatch() =>
        new(MessageDecodeErrorKind.EmptyBatch, BrokerErrorCode.InvalidArgument, "The batch contains no messages.");

    public static MessageDecodeError Refused(BrokerErrorCode code, string text) => new(MessageDecodeErrorKind.Refused, code, text);
}
