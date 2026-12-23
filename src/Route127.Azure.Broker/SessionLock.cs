namespace Route127.Azure.Broker;

/// <summary>
/// The lock of one receiver on a session. The object itself is the proof of ownership and is compared by reference, because
/// another receiver can lock a session with the same id later.
/// </summary>
internal sealed class SessionLock(SessionManager manager, Session session, long id, long endTicks) : ISessionLock
{
    /// <summary>The messages that were delivered under this lock and not settled, in ascending sequence number.</summary>
    public LinkedItems<SessionMessage, SessionMessage.InGroup> Delivered;

    /// <summary>
    /// The deferred messages that were received by number under this lock and not settled, in the order of the requests. They are
    /// deferred again when the lock ends, so they need no order, and adding one never searches the session.
    /// </summary>
    public LinkedItems<SessionMessage, SessionMessage.InGroup> Fetched;

    private long _endTicks = endTicks;

    public string SessionId { get; } = session.Id;

    public DateTimeOffset LockedUntil => new(EndTicks, TimeSpan.Zero);

    /// <summary>The number of the lock in its entity. Part of every lock token that is issued under it.</summary>
    public long Id { get; } = id;

    /// <summary>
    /// The session, or null after the lock has ended. Changes under the entity lock. The receiver can keep this object for a long
    /// time, and must not keep the session and its state with it.
    /// </summary>
    public Session? Session { get; set; } = session;

    /// <summary>The consumer that receives the messages, or null. Changes under the entity lock.</summary>
    public Consumer? Consumer { get; set; }

    /// <summary>When the lock ends, in UTC ticks. It is valid before this time, and no longer at it. Changes under the entity lock.</summary>
    public long EndTicks
    {
        get => Volatile.Read(ref _endTicks);
        set => Volatile.Write(ref _endTicks, value);
    }

    /// <summary>
    /// How many operations of transactions need this lock. It does not end before they have ended. Changes under the entity lock.
    /// </summary>
    public int PendingCount { get; set; }

    /// <summary>
    /// How many states wait for the commit of a transaction. Each is part of <see cref="PendingCount"/> as well. Changes under the
    /// entity lock.
    /// </summary>
    public int PendingStates { get; set; }

    /// <summary>
    /// The bytes that count for the entity in addition to the current state, so that every state that waits for a commit fits
    /// whatever happens to the current one. Zero without <see cref="PendingStates"/>. Changes under the entity lock.
    /// </summary>
    public long StateRoom { get; set; }

    /// <summary>Whether the receiver gave the lock up while <see cref="PendingCount"/> kept it. Changes under the entity lock.</summary>
    public bool IsReleased { get; set; }

    /// <summary>Whether this lock was issued by a manager. A lock of another entity proves nothing here.</summary>
    public bool IsFrom(SessionManager other) => ReferenceEquals(manager, other);

    public void Release() => manager.Release(this);
}
