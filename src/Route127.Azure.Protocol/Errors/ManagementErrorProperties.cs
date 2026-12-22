using Route127.Amqp;

namespace Route127.Azure.Protocol.Errors;

/// <summary>Writes the application properties with which a <c>$management</c> response reports a failure.</summary>
internal static class ManagementErrorProperties
{
    /// <summary>Writes the status and the condition, and returns the number of entries.</summary>
    /// <param name="writer">The output, inside the map of the application properties.</param>
    /// <param name="error">The failure.</param>
    public static int Write(ref AmqpWriter writer, in MappedError error)
    {
        writer.WriteString("statusCode"u8);
        writer.WriteInt32(error.StatusCode);
        writer.WriteString("statusDescription"u8);
        writer.WriteString(error.Error.Description);

        return 2 + WriteCondition(ref writer, in error);
    }

    /// <summary>Writes only the condition, for a response whose status is written elsewhere, and returns the number of entries.</summary>
    /// <remarks>
    /// .NET casts <c>errorCondition</c> to a symbol, and guesses from the status when it is missing. Go reads only
    /// <c>error-condition</c>.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs#L44-L62
    /// https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/internal/mgmt.go#L325-L330
    /// </remarks>
    public static int WriteCondition(ref AmqpWriter writer, in MappedError error)
    {
        writer.WriteString("errorCondition"u8);
        writer.WriteSymbol(error.Error.Condition.AsSpan());
        writer.WriteString("error-condition"u8);
        writer.WriteSymbol(error.Error.Condition.AsSpan());

        return 2;
    }
}
