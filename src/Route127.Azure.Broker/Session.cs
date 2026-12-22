namespace Route127.Azure.Broker;

/// <summary>
/// One session of an entity. Exists while it has messages, state or a lock. Changes only under the entity lock, through
/// <see cref="SessionTable"/>.
/// </summary>
internal sealed class Session(string id)
{
    /// <summary>All messages, in ascending sequence number.</summary>
    public LinkedItems<SessionMessage, SessionMessage.InSession> Messages;

    /// <summary>The messages that can be delivered, in ascending sequence number.</summary>
    public LinkedItems<SessionMessage, SessionMessage.InGroup> Ready;

    private Links<Session> _available;

    public string Id { get; } = id;

    /// <summary>The current lock, or null. It may have ended without the timer having rung.</summary>
    public SessionLock? Lock { get; set; }

    /// <summary>The state, or null when there is none. Never modified, only replaced.</summary>
    public byte[]? State { get; set; }

    /// <summary>When the state was last set or cleared, in UTC ticks. Zero when it never was.</summary>
    public long StateChangedTicks { get; set; }

    /// <summary>The number of messages that wait for their scheduled time.</summary>
    public int ScheduledCount { get; set; }

    /// <summary>The number of messages in any state.</summary>
    public int MessageCount { get; set; }

    /// <summary>Whether the session waits for a receiver.</summary>
    public bool IsAvailable => _available.IsLinked;

    /// <summary>The links in the list of available sessions.</summary>
    internal readonly struct Available : ILinks<Session>
    {
        public static ref Links<Session> Of(Session item) => ref item._available;
    }
}
