namespace Route127.Azure.Broker;

/// <summary>Removes messages that nobody has received.</summary>
internal static class BatchDeletion
{
    /// <summary>
    /// Removes ready messages in ascending sequence number, and returns how many. Locked, deferred and scheduled ones stay. Called
    /// under the entity lock.
    /// </summary>
    /// <remarks>
    /// It looks at every ready message until it has enough. The enqueued times do not always rise with the numbers: a message in a
    /// dead-letter subqueue keeps the time at which it was first stored, and one that was scheduled has its scheduled time, although
    /// others can be stored before the timer makes it active.
    /// </remarks>
    /// <param name="entity">The entity, which removes a message as if it was completed.</param>
    /// <param name="store">The messages of the entity.</param>
    /// <param name="maxCount">The largest number to remove.</param>
    /// <param name="enqueuedBefore">Only messages with an earlier enqueued time, in UTC ticks and whole milliseconds.</param>
    public static int Remove(MessageEntity entity, MessageStore store, int maxCount, long enqueuedBefore)
    {
        var count = 0;
        var from = 0L;
        while (count < maxCount && store.TryFindReady(from, out var number))
        {
            if (store[number].EnqueuedTicks < enqueuedBefore)
            {
                entity.RemoveMessage(number);
                count++;
            }

            from = number + 1;
        }

        return count;
    }

    /// <summary>
    /// Removes ready messages of one session, by the same rules. It looks only at the ready messages of that session. Called under
    /// the entity lock.
    /// </summary>
    /// <param name="entity">The entity, which removes a message as if it was completed.</param>
    /// <param name="store">The messages of the entity.</param>
    /// <param name="first">The first ready message of the session, or null when it has none.</param>
    /// <param name="maxCount">The largest number to remove.</param>
    /// <param name="enqueuedBefore">Only messages with an earlier enqueued time, in UTC ticks and whole milliseconds.</param>
    public static int Remove(MessageEntity entity, MessageStore store, SessionMessage? first, int maxCount, long enqueuedBefore)
    {
        var count = 0;
        var message = first;
        while (count < maxCount && message is not null)
        {
            // Before the removal, which takes the message out of the list.
            var next = message.NextInGroup;
            if (store[message.Number].EnqueuedTicks < enqueuedBefore)
            {
                entity.RemoveMessage(message.Number);
                count++;
            }

            message = next;
        }

        return count;
    }
}
