using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Errors;

/// <summary>The texts of errors, without the suffix that <see cref="ErrorMapper"/> adds.</summary>
internal static class ErrorTexts
{
    /// <summary>A Go live test checks this text.</summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/session_receiver_test.go#L230-L240</remarks>
    public const string SessionRequired =
        "It is not possible for an entity that requires sessions to create a non-sessionful message receiver.";

    private const string MissingEntityStart = "The messaging entity ";
    private const string MissingEntityEnd = " could not be found";

    /// <summary>
    /// Whether Java or JavaScript would read the text as a missing entity. JavaScript does so for every condition, so a
    /// name from a client must not turn another error into this one.
    /// </summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/core/core-amqp/src/errors.ts#L710-L719</remarks>
    public static bool ReportsMissingEntity(string text)
    {
        // The pattern is "The messaging entity .* could not be found", without regard to case.
        var start = text.IndexOf(MissingEntityStart, StringComparison.OrdinalIgnoreCase);
        return start >= 0
            && text.IndexOf(MissingEntityEnd, start + MissingEntityStart.Length, StringComparison.OrdinalIgnoreCase) >= 0;
    }

    /// <summary>.NET looks for "invalid filter type" after the last quotation mark.</summary>
    /// <remarks>https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L412-L456</remarks>
    public static string UnsupportedFilter(string linkName) =>
        $"The link '{ClientText.CleanName(linkName)}' contains invalid filter type. System only support Jms or Apache selector filter type.";

    /// <summary>Returns the text for a failure. The detail replaces it, unless SDKs or their tests depend on the text.</summary>
    public static string Get(BrokerError error, in ErrorContext context)
    {
        if (error.Code is not (BrokerErrorCode.EntityNotFound or BrokerErrorCode.MessageLockLost)
            && ClientText.CleanDetail(error.Detail) is { Length: > 0 } detail)
        {
            return detail;
        }

        // ErrorMapper explains why there is no default arm.
#pragma warning disable CS8524
        return error.Code switch
        {
            BrokerErrorCode.None => throw new ArgumentException("A success has no error text.", nameof(error)),
            BrokerErrorCode.EntityNotFound => MissingEntity(in context),
            BrokerErrorCode.EntityDisabled => $"The messaging entity{Quote(context.EntityPath)} is currently disabled.",
            BrokerErrorCode.EntityAlreadyExists => $"The messaging entity{Quote(context.EntityPath)} already exists.",
            BrokerErrorCode.MessageNotFound => "The requested message was not found.",
            BrokerErrorCode.MessageLockLost =>
                "The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue",
            BrokerErrorCode.SessionLockLost => "The session lock has expired. Accept the session again.",
            BrokerErrorCode.SessionCannotBeLocked =>
                $"The requested session{Quote(context.SessionId)} cannot be accepted. It may be locked by another receiver.",
            BrokerErrorCode.SessionNotFound => "No sessions were found.",
            BrokerErrorCode.Timeout => "The operation did not complete within the allotted timeout.",
            BrokerErrorCode.ServerBusy =>
                "The request was terminated because the entity is being throttled. Error code: 50009. Please wait 2 seconds and try again.",
            BrokerErrorCode.QuotaExceeded => QuotaExceeded(in context),
            BrokerErrorCode.MessageSizeExceeded => MessageSizeExceeded(in context),
            BrokerErrorCode.NotAllowed => "The operation is not allowed on this entity or in its current state.",
            BrokerErrorCode.NotSupported => "The operation is not supported.",
            BrokerErrorCode.InvalidArgument or BrokerErrorCode.ForwardingTargetNotFound => "An argument of the operation is invalid.",
            BrokerErrorCode.ArgumentOutOfRange => "An argument of the operation is outside its limits.",
            BrokerErrorCode.TransactionUnknown => "The transaction does not exist.",
            BrokerErrorCode.TransactionRolledBack => "The transaction was rolled back.",
            BrokerErrorCode.TransactionTimeout => "The transaction took too long.",
            BrokerErrorCode.InternalError => "The operation failed because of an internal error.",
        };
#pragma warning restore CS8524
    }

    private static string MissingEntity(in ErrorContext context)
    {
        var host = ClientText.CleanName(context.Host);
        var path = context.EntityPath.AsSpan();
        path = path.StartsWith('/') ? path[1..] : path;
        return $"{MissingEntityStart}'sb://{(host.Length == 0 ? "localhost" : host)}/{ClientText.CleanName(path)}'{MissingEntityEnd}.";
    }

    private static string QuotaExceeded(in ErrorContext context)
    {
        var kind = context.EntityKind?.ToString() ?? "entity";
        var text = $"The maximum entity size has been reached or exceeded for {kind}: '{ClientText.CleanName(context.EntityPath)}'.";
        return context is { Size: { } size, MaxSize: { } maximum }
            ? string.Create(
                CultureInfo.InvariantCulture,
                $"{text} Size of entity in bytes:{size}, Max entity size in bytes:{maximum}.")
            : text;
    }

    private static string MessageSizeExceeded(in ErrorContext context) =>
        context is { Size: { } size, MaxSize: { } maximum }
            ? string.Create(
                CultureInfo.InvariantCulture,
                $"The received message (size:{size} bytes) exceeds the limit ({maximum} bytes) currently allowed on the link.")
            : "The received message exceeds the limit currently allowed on the link.";

    /// <summary>Returns a space and the name in quotation marks, or nothing when there is no name.</summary>
    private static string Quote(string? name)
    {
        var clean = ClientText.CleanName(name);
        return clean.Length == 0 ? "" : $" '{clean}'";
    }
}
