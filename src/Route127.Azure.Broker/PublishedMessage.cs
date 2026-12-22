namespace Route127.Azure.Broker;

/// <summary>A message that a topic is publishing, with what its subscriptions share. Used by the thread that sends.</summary>
internal struct PublishedMessage(EncodedMessage message, string? sessionId, IMessagePropertyReaderFactory readers)
{
    private IMessagePropertyReader? _properties;

    /// <summary>The message of the sender.</summary>
    public EncodedMessage Message { get; } = message;

    /// <summary>Its session id, or null.</summary>
    public string? SessionId { get; } = sessionId;

    /// <summary>
    /// Reads <see cref="Message"/>. One reader serves all rules, and it is not created before a rule needs it: the default rule
    /// never does.
    /// </summary>
    public IMessagePropertyReader Properties => _properties ??= readers.Create(Message);

    /// <summary>What subscriptions store for <see cref="Message"/>. Null until one gets it.</summary>
    public TopicPayload? Payload { get; set; }

    /// <summary>
    /// The message with the reason why subscriptions that require sessions dead-letter it. Null until one needs it. All of them
    /// share it.
    /// </summary>
    public TopicPayload? WithoutSession { get; set; }

    /// <summary>Reads a changed copy of the message.</summary>
    public readonly IMessagePropertyReader Read(EncodedMessage changed) => readers.Create(changed);
}
