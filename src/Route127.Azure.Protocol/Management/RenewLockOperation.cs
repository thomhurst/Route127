using Route127.Amqp;

namespace Route127.Azure.Protocol.Management;

/// <summary>Extends the locks of messages. Any receiver can do that, over any connection.</summary>
internal sealed class RenewLockOperation : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:renew-lock";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Renew(in request));

    private static ManagementResult Renew(scoped in ManagementRequest request)
    {
        if (!request.Body.TryReadGuids("lock-tokens"u8, out var lockTokens, out var error))
        {
            return error;
        }

        // The reply has no place for separate results, so the first failure ends the request. Earlier locks stay renewed.
        var expirations = new long[lockTokens.Length];
        for (var i = 0; i < lockTokens.Length; i++)
        {
            var result = request.Entity.RenewLock(lockTokens[i]);
            if (!result.IsSuccess)
            {
                return result.Error;
            }

            expirations[i] = AmqpTimestamp.FromDateTime(result.Value.UtcDateTime);
        }

        return ManagementResult.Ok((ref writer) =>
        {
            var map = writer.BeginMap();
            writer.WriteString("expirations"u8);
            writer.WriteTimestampArray(expirations);
            writer.EndMap(map, 1);
        });
    }
}
