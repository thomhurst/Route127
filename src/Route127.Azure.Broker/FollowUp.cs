namespace Route127.Azure.Broker;

/// <summary>
/// What an operation leaves for after the entity lock, because it calls other code. <see cref="MessageEntity.Finish"/> does it.
/// </summary>
internal struct FollowUp
{
    /// <summary>Messages that failed too often, or null.</summary>
    public List<ExhaustedMessage>? Exhausted { get; private set; }

    /// <summary>Consumers that were removed because their session lock ended, or null.</summary>
    public List<Consumer>? Closed { get; private set; }

    /// <summary>Gets the memory for calls to <see cref="DeadLetter"/>, so that they cannot fail.</summary>
    public void Reserve(int exhausted)
    {
        var messages = Exhausted;
        Room.Ensure(ref messages, exhausted);
        Exhausted = messages;
    }

    /// <summary>Adds a message. Changes nothing when there is no memory for it.</summary>
    public void DeadLetter(in ExhaustedMessage message)
    {
        Reserve(1);
        Exhausted!.Add(message);
    }

    /// <summary>Adds a consumer. Changes nothing when there is no memory for it.</summary>
    public void NotifyClosed(Consumer consumer)
    {
        var consumers = Closed;
        Room.Ensure(ref consumers);
        consumers.Add(consumer);
        Closed = consumers;
    }
}
