namespace Route127.Azure.Broker;

/// <summary>The list that a message of a session is in, besides the list of all messages of the session.</summary>
internal enum SessionMessageGroup : byte
{
    /// <summary>None: it is scheduled, deferred or on its way to the dead-letter subqueue.</summary>
    None,

    /// <summary><see cref="Session.Ready"/>.</summary>
    Ready,

    /// <summary><see cref="SessionLock.Delivered"/>.</summary>
    Delivered,

    /// <summary><see cref="SessionLock.Fetched"/>.</summary>
    Fetched,
}

/// <summary>What a session knows about one of its messages. The message itself is in the <see cref="MessageStore"/>.</summary>
/// <remarks>Only entities that require sessions have these objects, so that others do not pay for them.</remarks>
internal sealed class SessionMessage(long number, Session session, bool isScheduled)
{
    private Links<SessionMessage> _inSession;
    private Links<SessionMessage> _inGroup;

    public long Number { get; } = number;

    public Session Session { get; } = session;

    /// <summary>The lock token while the message is in <see cref="SessionMessageGroup.Delivered"/> or <see cref="SessionMessageGroup.Fetched"/>.</summary>
    public Guid Token { get; set; }

    public SessionMessageGroup Group { get; set; }

    public bool IsScheduled { get; } = isScheduled;

    /// <summary>Whether a transaction has a settlement for this delivery.</summary>
    public bool IsPending { get; set; }

    /// <summary>The message of the session with the next lower number.</summary>
    public SessionMessage? Previous => _inSession.Previous;

    /// <summary>The message of the session with the next higher number.</summary>
    public SessionMessage? Next => _inSession.Next;

    /// <summary>The next message in the same <see cref="Group"/>.</summary>
    public SessionMessage? NextInGroup => _inGroup.Next;

    /// <summary>The links in <see cref="Session.Messages"/>.</summary>
    internal readonly struct InSession : ILinks<SessionMessage>
    {
        public static ref Links<SessionMessage> Of(SessionMessage item) => ref item._inSession;
    }

    /// <summary>
    /// The links in <see cref="Session.Ready"/>, <see cref="SessionLock.Delivered"/> or <see cref="SessionLock.Fetched"/>. A message
    /// is never in two of them.
    /// </summary>
    internal readonly struct InGroup : ILinks<SessionMessage>
    {
        public static ref Links<SessionMessage> Of(SessionMessage item) => ref item._inGroup;
    }
}
