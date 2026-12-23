namespace Route127.Azure.Broker;

/// <summary>The number of messages of one queue, topic or subscription by state.</summary>
/// <param name="Path">The path of the entity.</param>
/// <param name="Active">The messages that are ready, locked or waiting to be forwarded.</param>
/// <param name="Scheduled">The messages that wait for their scheduled time.</param>
/// <param name="Deferred">The deferred messages that are not locked.</param>
/// <param name="DeadLetter">The messages in the dead-letter and transfer dead-letter subqueues, in any state.</param>
public readonly record struct EntityMessageCounts(string Path, long Active, long Scheduled, long Deferred, long DeadLetter);
