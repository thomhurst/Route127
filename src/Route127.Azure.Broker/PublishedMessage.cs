namespace Route127.Azure.Broker;

/// <summary>A message that a topic is publishing, with what its subscriptions share. Used by the thread that sends.</summary>
/// <param name="message">The message of the sender.</param>
/// <param name="options">What the sender asked for.</param>
/// <param name="readers">Creates the readers of the message.</param>
/// <param name="areChunksHeld">Whether somebody holds the chunks of the message for as long as this send lasts, so that they are counted.</param>
internal struct PublishedMessage(
    EncodedMessage message, in SendOptions options, IMessagePropertyReaderFactory readers, bool areChunksHeld = false)
{
    private IMessagePropertyReader? _properties;
    private bool _areChunksHeld = areChunksHeld;
    private bool _areChunksReserved;

    /// <summary>The message of the sender.</summary>
    public EncodedMessage Message { get; } = message;

    /// <summary>Its session id, or null.</summary>
    public string? SessionId { get; } = options.SessionId;

    /// <summary>Its time-to-live, or null when the sender set none.</summary>
    public TimeSpan? TimeToLive { get; } = options.TimeToLive;

    /// <summary>
    /// Reads <see cref="Message"/>. One reader serves all rules, and it is not created before a rule needs it: the default rule
    /// never does.
    /// </summary>
    public IMessagePropertyReader Properties => _properties ??= readers.Create(Message);

    /// <summary>What subscriptions store for <see cref="Message"/>. Null until one gets it.</summary>
    public TopicPayload? Payload { get; set; }

    /// <summary>
    /// The message with the reason why subscriptions dead-letter it: its header is too large, or it has no session id and they
    /// require sessions. Null until one needs it. All of them share it.
    /// </summary>
    public TopicPayload? DeadLettered { get; set; }

    /// <summary>
    /// Returns the overhead of the chunks for one more payload. Every payload of the message has the same ones, so only the first
    /// counts them. Zero for a message without chunks.
    /// </summary>
    public long ReserveChunks()
    {
        var overhead = Message.GetChunkOverhead(withChunks: !_areChunksHeld);
        _areChunksReserved |= !_areChunksHeld;
        _areChunksHeld = true;

        return overhead;
    }

    /// <summary>
    /// Whether <see cref="ReserveChunks"/> has counted the chunks. True only once, for the payload that holds them first.
    /// </summary>
    public bool TakeReservedChunks()
    {
        var areReserved = _areChunksReserved;
        _areChunksReserved = false;

        return areReserved;
    }

    /// <summary>Reads a changed copy of the message.</summary>
    public readonly IMessagePropertyReader Read(EncodedMessage changed) => readers.Create(changed);
}
