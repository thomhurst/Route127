namespace Route127.Azure.Broker;

/// <summary>A copy of a message that is ready to be stored in a subscription.</summary>
/// <param name="Payload">
/// The message, with the reason and description when it goes to the dead-letter subqueue. The copy already holds it.
/// </param>
/// <param name="Index">The position of the message in its batch, which gives its number in the topic.</param>
/// <param name="SessionId">The session of the copy, or null.</param>
/// <param name="IsDeadLettered">Whether the copy goes to the dead-letter subqueue.</param>
internal readonly record struct TopicCopy(TopicPayload Payload, int Index, string? SessionId, bool IsDeadLettered);
