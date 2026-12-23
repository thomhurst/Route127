using System.Globalization;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Deletes messages without delivering them. A purge in an SDK repeats this until nothing is deleted.</summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/batch-delete</remarks>
internal sealed class BatchDeleteOperation : IManagementOperation
{
    /// <summary>The largest number of messages in one request, which is the limit of the Standard tier.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    internal const int MaxMessages = 500;

    /// <inheritdoc/>
    public string Name => "com.microsoft:batch-delete-messages";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Delete(in request));

    private static ManagementResult Delete(scoped in ManagementRequest request)
    {
        var body = request.Body;
        if (!body.TryReadRequiredInteger("message-count"u8, out var requested, out var error)
            || !body.TryReadRequiredTimestamp("enqueued-time-utc"u8, out var enqueuedBefore, out error)
            || !body.TryReadText("session-id"u8, out var sessionId, out error))
        {
            return error;
        }

        if (requested is < 1 or > MaxMessages)
        {
            // A live test of the JavaScript SDK expects this text:
            // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/internal/deleteMessages.spec.ts#L137-L148
            return new BrokerError(
                BrokerErrorCode.ArgumentOutOfRange,
                string.Create(CultureInfo.InvariantCulture, $"Message count should be between 1 and {MaxMessages}."));
        }

        // The session id always goes to the broker. Without it, messages of other sessions would be deleted.
        var result = request.Entity.DeleteMessages((int)requested, AmqpTimestamp.ToDateTime(enqueuedBefore), sessionId);
        if (!result.IsSuccess)
        {
            return result.Error;
        }

        // Zero is also a success with content: Python, JavaScript and Go need the count.
        var deleted = result.Value;
        return ManagementResult.Ok((ref writer) =>
        {
            var map = writer.BeginMap();
            writer.WriteString("message-count"u8);
            writer.WriteInt32(deleted);
            writer.EndMap(map, 1);
        });
    }
}
