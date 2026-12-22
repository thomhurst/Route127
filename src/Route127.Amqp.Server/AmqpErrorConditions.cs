namespace Route127.Amqp.Server;

/// <summary>The error conditions that the engine itself sends (AMQP 1.0 part 2, sections 2.8.15 to 2.8.17).</summary>
internal static class AmqpErrorConditions
{
    public const string InternalError = "amqp:internal-error";
    public const string DecodeError = "amqp:decode-error";
    public const string InvalidField = "amqp:invalid-field";
    public const string IllegalState = "amqp:illegal-state";
    public const string NotAllowed = "amqp:not-allowed";
    public const string NotImplemented = "amqp:not-implemented";
    public const string ResourceLimitExceeded = "amqp:resource-limit-exceeded";
    public const string FrameSizeTooSmall = "amqp:frame-size-too-small";
    public const string ConnectionForced = "amqp:connection:forced";
    public const string FramingError = "amqp:connection:framing-error";
    public const string UnattachedHandle = "amqp:session:unattached-handle";
    public const string HandleInUse = "amqp:session:handle-in-use";
    public const string Stolen = "amqp:link:stolen";
    public const string MessageSizeExceeded = "amqp:link:message-size-exceeded";
}
