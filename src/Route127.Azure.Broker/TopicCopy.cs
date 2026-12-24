namespace Route127.Azure.Broker;

/// <summary>A copy of a message that is ready to be stored in a subscription.</summary>
/// <param name="Payload">
/// The message, with the reason and description when it goes to the dead-letter subqueue. The copy already holds it.
/// </param>
/// <param name="Index">The position of the message in its batch, which gives its number in the topic.</param>
/// <param name="SessionId">The session of the copy, or null.</param>
/// <param name="TimeToLive">The time-to-live of the copy, or null when it has none of its own.</param>
/// <param name="IsDeadLettered">Whether the copy goes to the dead-letter subqueue.</param>
internal readonly record struct TopicCopy(TopicPayload Payload, int Index, string? SessionId, TimeSpan? TimeToLive, bool IsDeadLettered)
{
    /// <summary>What the record for this copy adds to the size of the topic, without its payload.</summary>
    public int RecordSize => Payload.Message.RecordSize;

    /// <summary>Returns the overhead of the record for this copy, without its payload.</summary>
    /// <param name="requiresSession">Whether the subscription requires sessions. Its dead-letter subqueue never does.</param>
    public int GetOverhead(bool requiresSession) =>
        MemoryOverhead.Record - RecordSize + (requiresSession && !IsDeadLettered ? MemoryOverhead.GetSessionMessage(SessionId!) : 0);

    /// <summary>Lets go of a copy that is not stored after all.</summary>
    public void Drop(bool requiresSession, EntitySize size)
    {
        Payload.Release();
        size.Release(RecordSize, GetOverhead(requiresSession));
    }
}
