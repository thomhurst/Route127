using System.Globalization;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Errors;

/// <summary>
/// The one table from broker errors to AMQP conditions, status codes and texts. SDKs decide from them which exception to
/// throw and whether to retry.
/// </summary>
/// <remarks>
/// The status codes are those of
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs#L19-L42.
/// docs/compatibility.md lists the values and texts that no source confirms. A permanent failure never gets a condition that is
/// not in this table, such as <c>amqp:decode-error</c>, because .NET tries again after every condition that it does not know.
/// </remarks>
internal static class ErrorMapper
{
    /// <summary>The error for a link that ends because there was no memory, also not for the text of another error. Has no tracking id.</summary>
    public static AmqpErrorInfo OutOfMemory => new(ErrorConditions.InternalError, "The server ran out of memory.");

    /// <summary>Translates a failure.</summary>
    /// <param name="error">The failure. A success is a programming error.</param>
    /// <param name="context">What the text can mention.</param>
    /// <param name="now">The time on the connection clock, as in the log.</param>
    public static MappedError Map(BrokerError error, in ErrorContext context, DateTimeOffset now)
    {
        var (condition, statusCode) = GetConditionAndStatus(error.Code);
        var text = ErrorTexts.Get(error, in context);
        if (error.Code != BrokerErrorCode.EntityNotFound && ErrorTexts.ReportsMissingEntity(text))
        {
            text = ErrorTexts.Get(new BrokerError(error.Code), default);
        }

        return Create(condition, statusCode, text, now);
    }

    /// <summary>The refusal of a link with a filter that is not supported.</summary>
    /// <param name="linkName">The name that the client gave the link.</param>
    /// <param name="now">The time on the connection clock, as in the log.</param>
    public static MappedError UnsupportedFilter(string linkName, DateTimeOffset now)
    {
        var text = ErrorTexts.UnsupportedFilter(linkName);
        return Refuse(ErrorTexts.ReportsMissingEntity(text) ? ErrorTexts.UnsupportedFilter("") : text, now);
    }

    /// <summary>The refusal of a receiver without a session on an entity that requires sessions.</summary>
    /// <param name="now">The time on the connection clock, as in the log.</param>
    public static MappedError SessionRequired(DateTimeOffset now) => Refuse(ErrorTexts.SessionRequired, now);

    private static MappedError Refuse(string text, DateTimeOffset now)
    {
        var (condition, statusCode) = GetConditionAndStatus(BrokerErrorCode.NotAllowed);
        return Create(condition, statusCode, text, now);
    }

    private static MappedError Create(string condition, int statusCode, string text, DateTimeOffset now)
    {
        var trackingId = Guid.NewGuid();
        var end = text[^1] == '.' ? "" : ".";
        var description = string.Create(
            CultureInfo.InvariantCulture,
            $"{text}{end} TrackingId:{trackingId}, SystemTracker:route127, Timestamp:{now.UtcDateTime:yyyy-MM-ddTHH:mm:ss}");
        return new MappedError(new AmqpErrorInfo(condition, description), statusCode, trackingId);
    }

    // There is no default arm, so that a new code without a mapping fails the build (CS8509). CS8524 is only about numbers
    // without a name, which throw.
#pragma warning disable CS8524
    private static (string Condition, int StatusCode) GetConditionAndStatus(BrokerErrorCode code) => code switch
    {
        BrokerErrorCode.None => throw new ArgumentException("A success has no error condition.", nameof(code)),
        BrokerErrorCode.EntityNotFound => (ErrorConditions.NotFound, 404),
        BrokerErrorCode.EntityDisabled => (ErrorConditions.EntityDisabled, 400),
        BrokerErrorCode.EntityAlreadyExists => (ErrorConditions.EntityAlreadyExists, 409),
        BrokerErrorCode.MessageNotFound => (ErrorConditions.MessageNotFound, 404),
        BrokerErrorCode.MessageLockLost => (ErrorConditions.MessageLockLost, 410),
        BrokerErrorCode.SessionLockLost => (ErrorConditions.SessionLockLost, 410),
        BrokerErrorCode.SessionCannotBeLocked => (ErrorConditions.SessionCannotBeLocked, 410),
        BrokerErrorCode.SessionNotFound => (ErrorConditions.SessionNotFound, 404),
        BrokerErrorCode.Timeout => (ErrorConditions.Timeout, 408),
        BrokerErrorCode.ServerBusy => (ErrorConditions.ServerBusy, 503),
        BrokerErrorCode.QuotaExceeded => (ErrorConditions.ResourceLimitExceeded, 403),
        BrokerErrorCode.MessageSizeExceeded => (ErrorConditions.MessageSizeExceeded, 403),
        BrokerErrorCode.NotAllowed => (ErrorConditions.NotAllowed, 400),
        BrokerErrorCode.NotSupported => (ErrorConditions.NotImplemented, 501),
        BrokerErrorCode.InvalidArgument or BrokerErrorCode.ForwardingTargetNotFound => (ErrorConditions.ArgumentError, 400),
        BrokerErrorCode.ArgumentOutOfRange => (ErrorConditions.ArgumentOutOfRange, 400),
        BrokerErrorCode.TransactionUnknown => (ErrorConditions.TransactionUnknownId, 400),
        BrokerErrorCode.TransactionRolledBack => (ErrorConditions.TransactionRollback, 400),
        BrokerErrorCode.TransactionTimeout => (ErrorConditions.TransactionTimeout, 408),
        BrokerErrorCode.InternalError => (ErrorConditions.InternalError, 500),
    };
#pragma warning restore CS8524
}
