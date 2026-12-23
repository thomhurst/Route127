using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>
/// Every reason for which the broker can refuse something. The protocol layer translates them for the client.
/// </summary>
public enum BrokerErrorCode
{
    /// <summary>No error.</summary>
    None,

    /// <summary>The entity does not exist.</summary>
    EntityNotFound,

    /// <summary>The status of the entity does not allow the operation.</summary>
    EntityDisabled,

    /// <summary>An entity with this name exists.</summary>
    EntityAlreadyExists,

    /// <summary>No message matches.</summary>
    MessageNotFound,

    /// <summary>The lock of the message has ended or never existed.</summary>
    MessageLockLost,

    /// <summary>The lock of the session has ended or belongs to another receiver.</summary>
    SessionLockLost,

    /// <summary>Another receiver has locked the session.</summary>
    SessionCannotBeLocked,

    /// <summary>The session does not exist.</summary>
    SessionNotFound,

    /// <summary>The wait ended without a result.</summary>
    Timeout,

    /// <summary>The broker is short of resources. The client can try again.</summary>
    ServerBusy,

    /// <summary>The entity is full, or the number of entities or filters has reached its limit.</summary>
    QuotaExceeded,

    /// <summary>The message or state is too large.</summary>
    MessageSizeExceeded,

    /// <summary>The operation is not allowed on this entity or in its current state.</summary>
    NotAllowed,

    /// <summary>The broker does not implement the operation.</summary>
    NotSupported,

    /// <summary>A value is invalid.</summary>
    InvalidArgument,

    /// <summary>The queue or topic to which an entity should forward its messages does not exist.</summary>
    ForwardingTargetNotFound,

    /// <summary>A value is outside its limits.</summary>
    ArgumentOutOfRange,

    /// <summary>The transaction does not exist.</summary>
    TransactionUnknown,

    /// <summary>The transaction was rolled back.</summary>
    TransactionRolledBack,

    /// <summary>The transaction took too long.</summary>
    TransactionTimeout,

    /// <summary>The broker has a defect.</summary>
    InternalError,
}

/// <summary>
/// The result of an operation. Expected refusals are values of this type; exceptions are only for programming errors.
/// The default value is success.
/// </summary>
/// <param name="Code">The reason, or <see cref="BrokerErrorCode.None"/>.</param>
/// <param name="Detail">More information for people, or null.</param>
public readonly record struct BrokerError(BrokerErrorCode Code, string? Detail = null)
{
    /// <summary>Whether the operation succeeded.</summary>
    public bool IsSuccess => Code == BrokerErrorCode.None;
}

/// <summary>The result of an operation that returns a value.</summary>
/// <remarks>
/// A result with neither an error nor a value, such as the default value for a reference type, was never set. It is a
/// failure with <see cref="BrokerErrorCode.InternalError"/>. For a value type, the default value is a successful zero.
/// </remarks>
/// <typeparam name="T">
/// The type of the value. It cannot be nullable, because a successful result always has a value. An operation for which
/// null is a successful answer has its own result type, such as <see cref="SessionStateResult"/>.
/// </typeparam>
/// <param name="Error">The reason of a failure, or the default value for success.</param>
/// <param name="Value">The value. Meaningful only for success.</param>
public readonly record struct BrokerResult<T>(BrokerError Error, T? Value)
    where T : notnull
{
    /// <summary>The reason of a failure, or the default value for success.</summary>
    public BrokerError Error
    {
        get => field.IsSuccess && Value is null
            ? new BrokerError(BrokerErrorCode.InternalError, "The operation returned neither a value nor an error.")
            : field;
        init;
    } = Error;

    /// <summary>Whether the operation succeeded, so that <see cref="Value"/> can be used.</summary>
    [MemberNotNullWhen(true, nameof(Value))]
    public bool IsSuccess => Error.IsSuccess;
}

/// <summary>The result of reading the state of a session.</summary>
/// <param name="Error">The reason of a failure, or the default value for success.</param>
/// <param name="State">The state. Null after success means that the session has none, which differs from empty.</param>
public readonly record struct SessionStateResult(BrokerError Error, ReadOnlyMemory<byte>? State);

/// <summary>The result of sending one message.</summary>
/// <param name="Error">The reason of a failure, or the default value for success.</param>
/// <param name="SequenceNumber">
/// The number of the stored message. A duplicate gets a number that belongs to no message. Zero in a transaction, unless the message is
/// scheduled: the others get their numbers at the commit. Meaningful only for success.
/// </param>
public readonly record struct SendResult(BrokerError Error, long SequenceNumber);
