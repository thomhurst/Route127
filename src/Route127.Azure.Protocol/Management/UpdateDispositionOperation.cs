using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Settles messages by lock token. SDKs use it when the link that received a message is gone.</summary>
internal sealed class UpdateDispositionOperation : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:update-disposition";

    /// <inheritdoc/>
    public bool IsTransactional => true;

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
        var settled = 0;
        foreach (var lockToken in lockTokens)
        {
            error = request.Entity.Settle(lockToken, in settlement, request.Transaction);
            if (!error.IsSuccess)
            {
                break;
            }

            settled++;
        }

        if (settled > 0)
        {
            request.Metrics?.OnSettled(kind, settled);
        }

        return error;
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
                // The protocol spells it like this.
                kind = SettlementKind.Defer;
                return true;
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
