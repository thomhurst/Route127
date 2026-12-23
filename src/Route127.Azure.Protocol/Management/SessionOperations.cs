using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Extends the lock of a session.</summary>
internal sealed class RenewSessionLockOperation(ISessionLinkFinder sessionLinks) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:renew-session-lock";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Renew(in request));

    private ManagementResult Renew(scoped in ManagementRequest request)
    {
        if (!SessionTarget.TryGet(in request, sessionLinks, out var target, out var error))
        {
            return error;
        }

        var result = target.Sessions.RenewLock(target.SessionId, target.Holder);
        if (!result.IsSuccess)
        {
            return result.Error;
        }

        var expiration = AmqpTimestamp.FromDateTime(result.Value.UtcDateTime);
        return ManagementResult.Ok((ref writer) =>
        {
            var map = writer.BeginMap();
            writer.WriteString("expiration"u8);
            writer.WriteTimestamp(expiration);
            writer.EndMap(map, 1);
        });
    }
}

/// <summary>Reads the state of a session.</summary>
internal sealed class GetSessionStateOperation(ISessionLinkFinder sessionLinks) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:get-session-state";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Get(in request));

    private ManagementResult Get(scoped in ManagementRequest request)
    {
        if (!SessionTarget.TryGet(in request, sessionLinks, out var target, out var error))
        {
            return error;
        }

        var result = target.Sessions.GetState(target.SessionId, target.Holder);
        if (!result.Error.IsSuccess)
        {
            return result.Error;
        }

        var state = result.State;
        return ManagementResult.Ok((ref writer) =>
        {
            var map = writer.BeginMap();
            writer.WriteString("session-state"u8);
            if (state is { } bytes)
            {
                writer.WriteBinary(bytes.Span);
            }
            else
            {
                writer.WriteNull();
            }

            writer.EndMap(map, 1);
        });
    }
}

/// <summary>Replaces or clears the state of a session.</summary>
internal sealed class SetSessionStateOperation(ISessionLinkFinder sessionLinks) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:set-session-state";

    /// <inheritdoc/>
    public bool IsTransactional => true;

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Set(in request));

    private ManagementResult Set(scoped in ManagementRequest request)
    {
        if (!SessionTarget.TryGet(in request, sessionLinks, out var target, out var error)
            || !request.Body.TryReadRequiredBinaryOrNull("session-state"u8, out var state, out var isNull, out error))
        {
            return error;
        }

        if (isNull)
        {
            return target.Sessions.SetState(target.SessionId, null, target.Holder, request.Transaction);
        }

        // The broker takes memory, and the request has only a span. It copies the bytes before it returns, so the array goes back.
        var buffer = ArrayPool<byte>.Shared.Rent(state.Length);
        try
        {
            state.CopyTo(buffer);
            return target.Sessions.SetState(target.SessionId, buffer.AsMemory(0, state.Length), target.Holder, request.Transaction);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}

/// <summary>The session that a request is about, and the lock that its sender claims to have.</summary>
/// <param name="Sessions">The sessions of the entity.</param>
/// <param name="SessionId">The id of the session. It can be empty.</param>
/// <param name="Holder">The lock of the link that the request names, or null when it names none.</param>
internal readonly record struct SessionTarget(ISessionManager Sessions, string SessionId, ISessionLock? Holder)
{
    /// <summary>Reads the session of a request. Returns false with the reason when the request must be refused.</summary>
    public static bool TryGet(
        scoped in ManagementRequest request, ISessionLinkFinder sessionLinks, out SessionTarget target, out BrokerError error)
    {
        target = default;
        if (request.Entity.Sessions is not { } sessions)
        {
            error = new BrokerError(BrokerErrorCode.NotAllowed, "The entity does not require sessions, so it has no session locks or state.");
            return false;
        }

        if (!request.Body.TryReadRequiredText("session-id"u8, out var sessionId, out error))
        {
            return false;
        }

        ISessionLock? holder = null;
        if (request.HasAssociatedLinkName)
        {
            holder = sessionLinks.Find(request.Connection, request.Entity, request.AssociatedLinkName, sessionId);
            if (holder is null)
            {
                // Without this, a receiver that lost its session could change the session of the next one.
                error = new BrokerError(BrokerErrorCode.SessionLockLost);
                return false;
            }

            if (!string.Equals(holder.SessionId, sessionId, StringComparison.Ordinal))
            {
                error = new BrokerError(
                    BrokerErrorCode.InvalidArgument, "The link in 'associated-link-name' belongs to another session than 'session-id'.");
                return false;
            }
        }

        target = new SessionTarget(sessions, sessionId, holder);
        return true;
    }
}
