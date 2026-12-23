namespace Route127.Azure.Broker;

/// <summary>The sessions of one entity. Implemented by the broker and called by the protocol layer.</summary>
/// <remarks>
/// Every member is thread-safe and takes the entity lock itself, under the same rules as <see cref="IMessageEntity"/>.
/// <para>
/// A <c>holder</c> argument is the lock that the caller believes it has. The operation returns
/// <see cref="BrokerErrorCode.SessionLockLost"/> when that lock is no longer current. Null means that the caller cannot tell
/// which receiver asked, so only the state of the session is checked: some receiver must have locked it.
/// </para>
/// </remarks>
public interface ISessionManager
{
    /// <summary>Locks a session.</summary>
    /// <remarks>
    /// Called on any thread and never blocks it. Only a call for the next available session waits. The wait holds no lock
    /// and can end on any thread. Cancellation removes the caller, and a session never stays locked by a cancelled call.
    /// The number of callers that wait and the number of locked sessions are limited. Above either, the result is
    /// <see cref="BrokerErrorCode.ServerBusy"/> at once.
    /// </remarks>
    /// <param name="sessionId">The session, or null for the next available one.</param>
    /// <param name="timeout">
    /// The longest wait, on <see cref="BrokerClocks.Connection"/>. The result is then <see cref="BrokerErrorCode.Timeout"/>.
    /// Zero does not wait, and <see cref="Timeout.InfiniteTimeSpan"/> waits without an end. Any other negative time throws an
    /// <see cref="ArgumentOutOfRangeException"/>.
    /// </param>
    /// <param name="ct">Cancelled when the caller no longer wants a session.</param>
    ValueTask<BrokerResult<ISessionLock>> AcceptAsync(string? sessionId, TimeSpan timeout, CancellationToken ct);

    /// <summary>Extends the lock of a session and returns its new end.</summary>
    /// <remarks>Called on any thread. Does not block.</remarks>
    BrokerResult<DateTimeOffset> RenewLock(string sessionId, ISessionLock? holder = null);

    /// <summary>Returns the state of a session. A successful null means that it has none, which differs from empty.</summary>
    /// <remarks>Called on any thread. Does not block. The returned memory is never modified.</remarks>
    SessionStateResult GetState(string sessionId, ISessionLock? holder = null);

    /// <summary>Replaces the state of a session. Null clears it.</summary>
    /// <remarks>
    /// Called on any thread. Does not block. Copies the bytes before it returns. With a transaction, the session stays locked until
    /// the transaction ends, and <see cref="GetState"/> returns the old state until it commits.
    /// </remarks>
    BrokerError SetState(string sessionId, ReadOnlyMemory<byte>? state, ISessionLock? holder = null, IBrokerTransaction? transaction = null);

    /// <summary>Lists session ids in ordinal order.</summary>
    /// <remarks>Called on any thread. Does not block. The returned list is a snapshot.</remarks>
    /// <param name="stateUpdatedAfter">Only sessions whose state changed after this time, or null for all active sessions.</param>
    /// <param name="skip">The number of sessions to leave out at the start.</param>
    /// <param name="top">The largest number to return.</param>
    BrokerResult<IReadOnlyList<string>> List(DateTimeOffset? stateUpdatedAfter, int skip, int top);
}

/// <summary>The lock that one receiver has on a session. Implemented by the broker and held by the protocol layer.</summary>
/// <remarks>Thread-safe. No member blocks.</remarks>
public interface ISessionLock
{
    /// <summary>The id of the session. Constant, so any thread can read it.</summary>
    string SessionId { get; }

    /// <summary>When the lock ends, on the broker clock. Any thread can read it. A renewal changes it.</summary>
    DateTimeOffset LockedUntil { get; }

    /// <summary>Ends the lock, so that the session can be accepted again. Does nothing when the lock has already ended.</summary>
    /// <remarks>Called on any thread, without an entity or outbox lock. Takes the entity lock.</remarks>
    void Release();
}
