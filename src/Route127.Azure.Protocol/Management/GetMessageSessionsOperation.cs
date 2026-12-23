using System.Globalization;
using System.Text;
using Route127.Amqp;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol.Management;

/// <summary>Lists the ids of sessions in ordinal order, one page at a time. It needs no session lock.</summary>
/// <remarks>
/// Java also sends <c>last-session-id</c>. It is ignored, because <c>skip</c> is enough to find the page.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response#enumerate-sessions
/// </remarks>
internal sealed class GetMessageSessionsOperation : IManagementOperation
{
    /// <summary>
    /// The largest number of ids in one reply. Our own choice. An id has at most 128 characters, so a reply stays below 4 MB. The
    /// client can set a lower limit for the size.
    /// </summary>
    internal const int MaxSessions = 10_000;

    // Everything in the map except the ids: its start, the key "sessions-ids", the start of the array, the key "skip" and an int.
    private const int MaxFixedLength = 9 + 14 + 10 + 6 + 5;

    /// <summary>The last millisecond of the year 9999. This time and later ones ask for every session.</summary>
    /// <remarks>The SDKs send <see cref="AmqpTimestamp.MaxValue"/>, which is one more.</remarks>
    internal const long AllSessionsTime = AmqpTimestamp.MaxValue - 1;

    /// <inheritdoc/>
    public string Name => "com.microsoft:get-message-sessions";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(List(in request));

    private static ManagementResult List(scoped in ManagementRequest request)
    {
        if (request.Entity.Sessions is not { } sessions)
        {
            return new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions, so it has none to list.");
        }

        var body = request.Body;
        if (!body.TryReadRequiredTimestamp("last-updated-time"u8, out var updatedAfter, out var error)
            || !body.TryReadRequiredInteger("skip"u8, out var requestedSkip, out error)
            || !body.TryReadRequiredInteger("top"u8, out var requestedTop, out error))
        {
            return error;
        }

        if (requestedSkip < 0)
        {
            return new BrokerError(BrokerErrorCode.ArgumentOutOfRange, "The value of 'skip' must not be negative.");
        }

        if (requestedTop < 1)
        {
            return new BrokerError(BrokerErrorCode.ArgumentOutOfRange, "The value of 'top' must be at least 1.");
        }

        // One more than the limit shows whether the page would be cut.
        var skip = (int)Math.Min(requestedSkip, int.MaxValue);
        var top = (int)Math.Min(requestedTop, MaxSessions + 1);
        DateTimeOffset? stateUpdatedAfter = updatedAfter >= AllSessionsTime ? null : AmqpTimestamp.ToDateTime(updatedAfter);
        var result = sessions.List(stateUpdatedAfter, skip, top);
        if (!result.IsSuccess)
        {
            return result.Error;
        }

        string[] ids = [.. result.Value];
        if (ids.Length == 0)
        {
            return ManagementResult.NothingFoundWith(ErrorConditions.SessionNotFound);
        }

        // A shorter page is not an option: the SDKs take a page with fewer ids than they asked for as the last one.
        // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/src/serviceBusClient.ts#L618
        if (ids.Length > MaxSessions)
        {
            return new BrokerError(
                BrokerErrorCode.ArgumentOutOfRange,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"One reply can have at most {MaxSessions} sessions, and more match. Ask for fewer sessions with 'top'."));
        }

        if (GetMaxLength(ids) > request.MaxBodySize)
        {
            return new BrokerError(
                BrokerErrorCode.MessageSizeExceeded,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The sessions do not fit into one reply of at most {request.MaxReplySize} bytes. Ask for fewer sessions with 'top'."));
        }

        var nextSkip = skip + ids.Length;
        return ManagementResult.Ok((ref writer) =>
        {
            var map = writer.BeginMap();

            // The name has this spelling in every SDK.
            writer.WriteString("sessions-ids"u8);
            writer.WriteStringArray(ids);
            writer.WriteString("skip"u8);
            writer.WriteInt32(nextSkip);
            writer.EndMap(map, 2);
        });
    }

    /// <summary>Returns a size that is enough for the map of the reply.</summary>
    private static long GetMaxLength(string[] ids)
    {
        var length = (long)MaxFixedLength;
        foreach (var id in ids)
        {
            length += sizeof(int) + Encoding.UTF8.GetByteCount(id);
        }

        return length;
    }
}
