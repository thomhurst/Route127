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

    public void DeadLetter(in ExhaustedMessage message) => (Exhausted ??= []).Add(message);

    public void NotifyClosed(Consumer consumer) => (Closed ??= []).Add(consumer);
}
