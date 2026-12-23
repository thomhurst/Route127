using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;
using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>A call to <see cref="ISessionManager.List"/>.</summary>
public sealed record RecordedSessionListing(DateTimeOffset? StateUpdatedAfter, int Skip, int Top);

/// <summary>
/// Sessions that become available when a test says so. Locks do not expire: call <see cref="FakeSessionLock.Release"/>.
/// </summary>
/// <param name="connectionClock">The clock for the wait of <see cref="AcceptAsync"/>.</param>
public sealed class FakeSessionManager(TimeProvider? connectionClock = null) : ISessionManager
{
    private readonly TimeProvider _connectionClock = connectionClock ?? TimeProvider.System;
    private readonly Channel<string> _available = Channel.CreateUnbounded<string>();
    private readonly Lock _lock = new();
    private readonly Dictionary<string, FakeSessionLock> _locks = [];
    private readonly Dictionary<string, ReadOnlyMemory<byte>> _states = [];
    private readonly Recording<string> _renewals = new();
    private readonly Recording<RecordedSessionListing> _listings = new();

    /// <summary>The end that new and renewed locks get.</summary>
    public DateTimeOffset LockedUntil { get; set; }

    /// <summary>What <see cref="List"/> takes its page from, or null for the sessions that are locked or have state.</summary>
    public IReadOnlyList<string>? ListedSessions { get; set; }

    /// <summary>When set to a failure, <see cref="List"/> returns it.</summary>
    public BrokerError ListError { get; set; }

    public IReadOnlyList<string> Renewals => _renewals.ToSnapshot();

    /// <summary>The listings that succeeded.</summary>
    public IReadOnlyList<RecordedSessionListing> Listings => _listings.ToSnapshot();

    /// <summary>Gives a session to the next call that asks for any session. It is skipped if it is locked at that time.</summary>
    public void MakeAvailable(string sessionId) => _available.Writer.TryWrite(sessionId);

    public async ValueTask<BrokerResult<ISessionLock>> AcceptAsync(string? sessionId, TimeSpan timeout, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (sessionId is not null)
        {
            return TryLock(sessionId, out var requested)
                ? new BrokerResult<ISessionLock>(default, requested)
                : new BrokerResult<ISessionLock>(new BrokerError(BrokerErrorCode.SessionCannotBeLocked), null);
        }

        // Before the wait, so that a time-out of zero still finds an available session.
        while (_available.Reader.TryRead(out var next))
        {
            if (TryLock(next, out var sessionLock))
            {
                return new BrokerResult<ISessionLock>(default, sessionLock);
            }
        }

        using var timer = new CancellationTokenSource(timeout, _connectionClock);
        using var either = CancellationTokenSource.CreateLinkedTokenSource(ct, timer.Token);
        try
        {
            while (true)
            {
                var next = await _available.Reader.ReadAsync(either.Token).ConfigureAwait(false);
                if (TryLock(next, out var sessionLock))
                {
                    return new BrokerResult<ISessionLock>(default, sessionLock);
                }
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return new BrokerResult<ISessionLock>(new BrokerError(BrokerErrorCode.Timeout), null);
        }
    }

    public BrokerResult<DateTimeOffset> RenewLock(string sessionId, ISessionLock? holder = null)
    {
        lock (_lock)
        {
            if (!IsHeld(sessionId, holder))
            {
                return new BrokerResult<DateTimeOffset>(new BrokerError(BrokerErrorCode.SessionLockLost), default);
            }

            _locks[sessionId].LockedUntil = LockedUntil;
            _renewals.Add(sessionId);

            return new BrokerResult<DateTimeOffset>(default, LockedUntil);
        }
    }

    public SessionStateResult GetState(string sessionId, ISessionLock? holder = null)
    {
        lock (_lock)
        {
            if (!IsHeld(sessionId, holder))
            {
                return new SessionStateResult(new BrokerError(BrokerErrorCode.SessionLockLost), null);
            }

            // Without the cast, null would become an empty ReadOnlyMemory through its conversion from an array.
            return new SessionStateResult(
                default, _states.TryGetValue(sessionId, out var state) ? state : (ReadOnlyMemory<byte>?)null);
        }
    }

    /// <summary>Sets the state at once, also in a transaction.</summary>
    public BrokerError SetState(
        string sessionId, ReadOnlyMemory<byte>? state, ISessionLock? holder = null, IBrokerTransaction? transaction = null)
    {
        lock (_lock)
        {
            if (!IsHeld(sessionId, holder))
            {
                return new BrokerError(BrokerErrorCode.SessionLockLost);
            }

            if (state is { } bytes)
            {
                _states[sessionId] = bytes.ToArray();
            }
            else
            {
                _states.Remove(sessionId);
            }

            return default;
        }
    }

    /// <summary>
    /// Lists <see cref="ListedSessions"/>, or else the sessions that are locked or have state. Ignores
    /// <paramref name="stateUpdatedAfter"/>.
    /// </summary>
    public BrokerResult<IReadOnlyList<string>> List(DateTimeOffset? stateUpdatedAfter, int skip, int top)
    {
        lock (_lock)
        {
            if (!ListError.IsSuccess)
            {
                return new BrokerResult<IReadOnlyList<string>>(ListError, null);
            }

            _listings.Add(new RecordedSessionListing(stateUpdatedAfter, skip, top));
            var sessions = ListedSessions ?? _locks.Keys.Union(_states.Keys);
            return new BrokerResult<IReadOnlyList<string>>(
                default, [.. sessions.Order(StringComparer.Ordinal).Skip(skip).Take(top)]);
        }
    }

    internal void Release(FakeSessionLock sessionLock)
    {
        lock (_lock)
        {
            if (IsHeld(sessionLock.SessionId, sessionLock))
            {
                _locks.Remove(sessionLock.SessionId);
            }
        }
    }

    private bool TryLock(string sessionId, [NotNullWhen(true)] out ISessionLock? sessionLock)
    {
        lock (_lock)
        {
            var candidate = new FakeSessionLock(this, sessionId) { LockedUntil = LockedUntil };
            sessionLock = _locks.TryAdd(sessionId, candidate) ? candidate : null;

            return sessionLock is not null;
        }
    }

    private bool IsHeld(string sessionId, ISessionLock? holder) =>
        _locks.TryGetValue(sessionId, out var current) && (holder is null || ReferenceEquals(holder, current));
}

/// <summary>A lock of a <see cref="FakeSessionManager"/>.</summary>
public sealed class FakeSessionLock : ISessionLock
{
    private readonly FakeSessionManager _manager;
    private long _lockedUntilTicks;

    internal FakeSessionLock(FakeSessionManager manager, string sessionId)
    {
        _manager = manager;
        SessionId = sessionId;
    }

    public string SessionId { get; }

    public DateTimeOffset LockedUntil
    {
        get => new(Volatile.Read(ref _lockedUntilTicks), TimeSpan.Zero);
        internal set => Volatile.Write(ref _lockedUntilTicks, value.UtcTicks);
    }

    public void Release() => _manager.Release(this);
}
