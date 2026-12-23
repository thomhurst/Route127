namespace Route127.Azure.Broker;

/// <summary>
/// Reserves deferred messages for a receive by sequence number. Every member is called under the entity lock.
/// </summary>
/// <remarks>
/// A reserved message is in the state <see cref="StoredState.Locked"/> and keeps <see cref="StoredMessage.IsDeferred"/>, which
/// tells that it returns to <see cref="StoredState.Deferred"/> when it is not removed. The store finds messages by number, so
/// deferred ones need no index of their own.
/// </remarks>
internal static class DeferredMessages
{
    /// <summary>Reserves every requested message, or none when it returns an error.</summary>
    /// <remarks>
    /// A number that occurs twice is refused, because its message is already reserved the second time. Which answer Azure gives is
    /// unconfirmed: see docs/compatibility.md.
    /// </remarks>
    /// <param name="store">The messages of the entity.</param>
    /// <param name="sequenceNumbers">The numbers.</param>
    /// <param name="session">The session that the messages must belong to, or null when the entity does not require sessions.</param>
    /// <param name="sessions">The sessions of the entity, or null.</param>
    public static BrokerError Reserve(MessageStore store, ReadOnlySpan<long> sequenceNumbers, Session? session, SessionManager? sessions)
    {
        for (var i = 0; i < sequenceNumbers.Length; i++)
        {
            var number = sequenceNumbers[i];
            if (store.TryGetState(number, out var state) && state == StoredState.Deferred
                && (sessions is null || sessions.IsInSession(number, session!)))
            {
                store.SetState(number, StoredState.Locked);
                continue;
            }

            Return(store, sequenceNumbers[..i]);

            return new BrokerError(
                BrokerErrorCode.MessageNotFound, $"There is no deferred message with the sequence number {number} that can be received.");
        }

        return default;
    }

    /// <summary>Undoes <see cref="Reserve"/> for messages that have no lock yet.</summary>
    public static void Return(MessageStore store, ReadOnlySpan<long> sequenceNumbers)
    {
        foreach (var number in sequenceNumbers)
        {
            store.SetState(number, StoredState.Deferred);
        }
    }
}
