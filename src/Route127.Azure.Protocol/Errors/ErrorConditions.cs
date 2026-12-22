namespace Route127.Azure.Protocol.Errors;

/// <summary>The error conditions that this layer sends: those of AMQP 1.0, and those that Service Bus adds.</summary>
/// <remarks>
/// AMQP 1.0 part 2, section 2.8.15, and part 4, section 4.5.8. The names of Service Bus are in
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpClientConstants.cs#L58-L76
/// </remarks>
internal static class ErrorConditions
{
    public const string DecodeError = "amqp:decode-error";
    public const string InternalError = "amqp:internal-error";
    public const string MessageSizeExceeded = "amqp:link:message-size-exceeded";
    public const string NotAllowed = "amqp:not-allowed";
    public const string NotFound = "amqp:not-found";
    public const string NotImplemented = "amqp:not-implemented";
    public const string ResourceLimitExceeded = "amqp:resource-limit-exceeded";
    public const string TransactionRollback = "amqp:transaction:rollback";
    public const string TransactionTimeout = "amqp:transaction:timeout";
    public const string TransactionUnknownId = "amqp:transaction:unknown-id";

    public const string ArgumentError = "com.microsoft:argument-error";
    public const string ArgumentOutOfRange = "com.microsoft:argument-out-of-range";
    public const string EntityAlreadyExists = "com.microsoft:entity-already-exists";
    public const string EntityDisabled = "com.microsoft:entity-disabled";
    public const string MessageLockLost = "com.microsoft:message-lock-lost";
    public const string MessageNotFound = "com.microsoft:message-not-found";
    public const string ServerBusy = "com.microsoft:server-busy";
    public const string SessionCannotBeLocked = "com.microsoft:session-cannot-be-locked";
    public const string SessionLockLost = "com.microsoft:session-lock-lost";
    public const string SessionNotFound = "com.microsoft:session-not-found";
    public const string Timeout = "com.microsoft:timeout";
}
