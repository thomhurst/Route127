using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Settles messages by lock token. SDKs use it when the link that received a message is gone.</summary>
internal sealed class UpdateDispositionOperation : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:update-disposition";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Settle(in request));

    private static ManagementResult Settle(scoped in ManagementRequest request)
    {
        // Everything is read before the first message is settled, so an invalid request changes nothing.
        var body = request.Body;
        if (!body.TryReadGuids("lock-tokens"u8, out var lockTokens, out var error)
            || !body.TryReadRequiredText("disposition-status"u8, out var status, out error)
            || !TryGetKind(status, out var kind, out error)
            || !body.TryReadText("deadletter-reason"u8, out var reason, out error)
            || !body.TryReadText("deadletter-description"u8, out var description, out error)
            || !body.TryReadText("session-id"u8, out var sessionId, out error)
            || !TryReadChanges(body, out var changes, out error))
        {
            return error;
        }

        if (kind == SettlementKind.DeadLetter)
        {
            RemoveReplaced(changes, "DeadLetterReason", reason);
            RemoveReplaced(changes, "DeadLetterErrorDescription", description);
        }

        var settlement = new Settlement(kind)
        {
            PropertiesToModify = changes is { Count: > 0 } ? changes : null,
            DeadLetterReason = reason,
            DeadLetterDescription = description,
            SessionId = sessionId,
        };

        // The reply has no place for separate results, so the first failure ends the request. Earlier messages stay settled.
        foreach (var lockToken in lockTokens)
        {
            error = Settle(request.Entity, lockToken, in settlement);
            if (!error.IsSuccess)
            {
                return error;
            }
        }

        return default;
    }

    private static BrokerError Settle(IMessageEntity entity, Guid lockToken, in Settlement settlement)
    {
        try
        {
            return entity.Settle(lockToken, in settlement);
        }
        catch (ArgumentException)
        {
            // From the rewriter, as on a receiver link. The message keeps its lock, so the client can settle it in another way.
            return new BrokerError(BrokerErrorCode.InvalidArgument, "The message would have too many application properties.");
        }
    }

    private static bool TryGetKind(string status, out SettlementKind kind, out BrokerError error)
    {
        error = default;
        switch (status)
        {
            case "completed":
                kind = SettlementKind.Complete;
                return true;
            case "abandoned":
                kind = SettlementKind.Abandon;
                return true;
            case "suspended":
                kind = SettlementKind.DeadLetter;
                return true;
            case "defered":
                // The protocol spells it like this. https://github.com/thomhurst/Route127/issues/29
                kind = SettlementKind.Defer;
                error = new BrokerError(BrokerErrorCode.NotSupported, "Deferring messages is not supported yet.");
                return false;
            default:
                kind = default;
                error = new BrokerError(
                    BrokerErrorCode.InvalidArgument,
                    $"The value '{ClientText.CleanName(status)}' of 'disposition-status' is not supported.");
                return false;
        }
    }

    private static bool TryReadChanges(in ManagementBody body, out List<PropertyChange>? changes, out BrokerError error)
    {
        changes = null;
        error = default;
        if (!body.TryFind("properties-to-modify"u8, out var encoded))
        {
            return true;
        }

        changes = PropertyChangeReader.Read(encoded, out var reason);
        error = reason is null ? default : new BrokerError(BrokerErrorCode.InvalidArgument, $"'properties-to-modify' is invalid. {reason}");
        return reason is null;
    }

    /// <summary>Removes the changes of a property that also has its own key in the request, because that key wins.</summary>
    private static void RemoveReplaced(List<PropertyChange>? changes, string name, string? value)
    {
        if (value is not null)
        {
            changes?.RemoveAll(change => change.Name.Equals(name, StringComparison.OrdinalIgnoreCase));
        }
    }
}
