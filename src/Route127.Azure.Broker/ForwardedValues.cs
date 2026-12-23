namespace Route127.Azure.Broker;

/// <summary>
/// What a message keeps when it moves to another entity. The default value is that of a message from a client, unless that is a large
/// one whose chunks count already: see <see cref="ForReceived"/>.
/// </summary>
/// <param name="EnqueuedSequenceNumber">Its number in the entity to which it was first sent, or 0 when that is the new entity.</param>
/// <param name="HopCount">How often it was forwarded, with this time.</param>
/// <param name="DeadLetterSource">The entity whose dead-letter subqueue it came from, or null.</param>
/// <param name="Credit">
/// The memory that its source gives back once it has left, for <see cref="MemoryBudget.TryReserve(long, ForwardingCredit?)"/>. Not stored with the message.
/// Null when no source counts it.
/// </param>
internal readonly record struct ForwardedValues(
    long EnqueuedSequenceNumber, byte HopCount, string? DeadLetterSource, ForwardingCredit? Credit = null)
{
    /// <summary>
    /// Whether the source holds the chunks of a large message, which it does until the message has left. The source is an entity, or
    /// the connection on which the message arrived.
    /// </summary>
    public bool AreChunksHeld => Credit is not null;

    /// <summary>
    /// Returns the values for messages from a client. The chunks of a large one are counted since they arrived, and that part of the
    /// send is therefore reserved. Without a large one, the default value.
    /// </summary>
    public static ForwardedValues ForReceived(ReadOnlySpan<EnqueueItem> items)
    {
        var held = 0L;
        foreach (ref readonly var item in items)
        {
            held += item.Message.ReceivedBytes;
        }

        return held == 0 ? default : new ForwardedValues(0, 0, null, ForwardingCredit.ForReceived(held));
    }
}

/// <summary>What one attempt to forward a message does to the memory budget, so that its reservations are judged together.</summary>
/// <param name="Returned">The bytes that the source gives back once the message has left.</param>
/// <param name="Reserved">The bytes that the attempt has reserved so far.</param>
/// <param name="Shared">The bytes that the source holds together with others. They go back once the last of them lets go.</param>
/// <param name="Hop">How often the message was forwarded, with this time: from 1 to <see cref="Forwarding.MaxHops"/>.</param>
/// <param name="IsReceived">Whether the source is the connection of a client: see <see cref="ForReceived"/>.</param>
internal readonly record struct ForwardingCredit(long Returned, long Reserved = 0, long Shared = 0, int Hop = 1, bool IsReceived = false)
{
    /// <summary>
    /// Returns the credit of messages from a client whose chunks are counted already. They have arrived completely, so the little that
    /// is missing is not refused because of what others use, but only when everything together is larger than the budget.
    /// </summary>
    public static ForwardingCredit ForReceived(long held) => new(Returned: 0, Reserved: held, IsReceived: true);

    /// <summary>Returns the credit after another reservation of the same attempt.</summary>
    public ForwardingCredit Use(long bytes) => this with { Reserved = Reserved + bytes };
}

/// <summary>A message that a <see cref="Forwarder"/> has claimed. Nobody else can receive or remove it.</summary>
/// <param name="Number">Its number in the source. Zero in a <see cref="TransferList"/>.</param>
/// <param name="Message">The message.</param>
/// <param name="Destination">The name of the queue or topic that gets it.</param>
/// <param name="Values">Its values before this hop, except that the dead-letter source is already the one for the destination.</param>
/// <param name="Options">What the sender asked for. Null when only the message itself still tells.</param>
internal readonly record struct ClaimedMessage(
    long Number, EncodedMessage Message, string Destination, ForwardedValues Values, SendOptions? Options);

/// <summary>Why a message could not be forwarded.</summary>
/// <param name="Reason">The dead-letter reason.</param>
/// <param name="Description">The dead-letter description.</param>
/// <param name="IsUndeliverable">
/// Whether the message itself is the problem, and not its destination. It then belongs in the dead-letter subqueue of the source,
/// and otherwise in the subqueue for transfers.
/// </param>
/// <param name="IsPartlySent">Whether the destination can have the message, or some of its subscriptions, because sending threw.</param>
internal readonly record struct TransferFailure(string Reason, string? Description, bool IsUndeliverable, bool IsPartlySent = false);
