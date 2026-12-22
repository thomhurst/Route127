namespace Route127.Azure.Protocol;

/// <summary>The error conditions that this layer sends (AMQP 1.0 part 2, section 2.8.15, and those of Service Bus).</summary>
internal static class ErrorConditions
{
    public const string DecodeError = "amqp:decode-error";
    public const string NotAllowed = "amqp:not-allowed";
    public const string NotFound = "amqp:not-found";
    public const string NotImplemented = "amqp:not-implemented";
    public const string ServerBusy = "com.microsoft:server-busy";
}
