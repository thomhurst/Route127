using Route127.Amqp;

namespace Route127.Azure.Protocol;

/// <summary>The rule that gives the time-to-live of a message from its header and properties.</summary>
internal static class MessageTimeToLive
{
    /// <summary>The time-to-live of a message that never expires, as in the .NET SDK.</summary>
    public static readonly TimeSpan Never = TimeSpan.MaxValue;

    // In milliseconds. Anything longer is out of range when it is added to any DateTimeOffset.
    private const long MaxMilliseconds = 315_537_897_599_999;

    /// <summary>
    /// Returns the time-to-live that the sender asked for, <see cref="Never"/> when it is too long to expire, or null when the
    /// sender set none.
    /// </summary>
    /// <remarks>
    /// The header field ends at about 49.7 days. For a longer time, the SDKs send its maximum and the exact times in the
    /// properties:
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/core/Azure.Core.Amqp/src/Shared/AmqpAnnotatedMessageConverter.cs#L247-L268
    /// </remarks>
    /// <param name="header">The field ttl of the header, in milliseconds.</param>
    /// <param name="creationTime">The property creation-time.</param>
    /// <param name="absoluteExpiryTime">The property absolute-expiry-time.</param>
    public static TimeSpan? Get(uint? header, long? creationTime, long? absoluteExpiryTime)
    {
        if (header is not { } milliseconds)
        {
            return null;
        }

        if (milliseconds == uint.MaxValue && creationTime is { } created && absoluteExpiryTime is { } expires)
        {
            // The sender chooses both values, so the difference can be outside the range of a long.
            var difference = (Int128)expires - created;
            if (difference > milliseconds)
            {
                // The SDKs cut an expiry time that is out of range to the maximum, so that one means "never".
                return difference > MaxMilliseconds || AmqpTimestamp.ToDateTime(expires) == DateTime.MaxValue
                    ? Never
                    : TimeSpan.FromTicks((long)difference * TimeSpan.TicksPerMillisecond);
            }
        }

        return TimeSpan.FromTicks(milliseconds * TimeSpan.TicksPerMillisecond);
    }
}
