using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure.Broker;

/// <summary>The log events of the broker. None is logged while a broker lock is held.</summary>
internal static partial class BrokerLog
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Information, Message = "Created {Kind} {Entity}.")]
    public static partial void EntityCreated(ILogger logger, EntityKind kind, LogText entity);

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "Updated {Kind} {Entity}.")]
    public static partial void EntityUpdated(ILogger logger, EntityKind kind, LogText entity);

    [LoggerMessage(EventId = 3, Level = LogLevel.Information, Message = "Deleted {Kind} {Entity}.")]
    public static partial void EntityDeleted(ILogger logger, EntityKind kind, LogText entity);

    [LoggerMessage(EventId = 4, Level = LogLevel.Warning, Message = "The memory budget of {BudgetInBytes} bytes is used. New messages are refused until usage is below {ResumeInBytes} bytes. Other times since the last such warning, at most one a minute: {UnloggedTimes}.")]
    public static partial void MemoryBudgetReached(ILogger logger, long budgetInBytes, long resumeInBytes, long unloggedTimes);

    [LoggerMessage(EventId = 5, Level = LogLevel.Warning, Message = "Memory usage is below {ResumeInBytes} bytes again. New messages are accepted.")]
    public static partial void MemoryBudgetCleared(ILogger logger, long resumeInBytes);

    [LoggerMessage(EventId = 6, Level = LogLevel.Warning, Message = "{Entity} is full and refuses messages. Its limit is {MaxSizeInBytes} bytes. Refusals since the last such warning, at most one a minute: {UnloggedRefusals}.")]
    public static partial void EntityFull(ILogger logger, LogText entity, long maxSizeInBytes, long unloggedRefusals);

    [LoggerMessage(EventId = 7, Level = LogLevel.Error, Message = "The reason {Reason} could not be added to a message of {Entity}. It is dead-lettered without a reason.")]
    public static partial void AddingReasonFailed(ILogger logger, Exception exception, LogText reason, LogText entity);

    // A warning, because the message of a client causes it and not a defect.
    [LoggerMessage(EventId = 8, Level = LogLevel.Warning, Message = "The reason {Reason} does not fit in a message of {Entity}: {Error}. It is dead-lettered without a reason. Others since the last such warning, at most one a minute: {UnloggedRefusals}.")]
    public static partial void ReasonRefused(ILogger logger, LogText reason, LogText entity, BrokerErrorCode error, long unloggedRefusals);

    [LoggerMessage(EventId = 9, Level = LogLevel.Error, Message = "Message {SequenceNumber} of {Entity} could not be moved to the dead-letter queue. If there was no memory for it, it is available again. Otherwise it stays locked and nobody can receive it.")]
    public static partial void DeadLetteringFailed(ILogger logger, Exception exception, long sequenceNumber, LogText entity);

    [LoggerMessage(EventId = 10, Level = LogLevel.Debug, Message = "Moved message {SequenceNumber} of {Entity} to its dead-letter queue: {Reason}.")]
    public static partial void DeadLettered(ILogger logger, long sequenceNumber, LogText entity, LogText reason);

    [LoggerMessage(EventId = 11, Level = LogLevel.Debug, Message = "Stored {Count} messages for {Entity} directly in its dead-letter queue.")]
    public static partial void CopiesDeadLettered(ILogger logger, int count, LogText entity);

    [LoggerMessage(EventId = 12, Level = LogLevel.Debug, Message = "Removed {Count} expired messages from {Entity}.")]
    public static partial void ExpiredRemoved(ILogger logger, int count, LogText entity);

    // The number is 0 for a message that a transaction sends via the entity, because the entity never stores it.
    [LoggerMessage(EventId = 13, Level = LogLevel.Debug, Message = "Forwarded message {SequenceNumber} of {Entity} to {Destination}.")]
    public static partial void Forwarded(ILogger logger, long sequenceNumber, LogText entity, LogText destination);

    [LoggerMessage(EventId = 14, Level = LogLevel.Debug, Message = "Message {SequenceNumber} of {Entity} could not be forwarded to {Destination} and moved to a dead-letter queue: {Reason}.")]
    public static partial void ForwardingFailed(ILogger logger, long sequenceNumber, LogText entity, LogText destination, LogText reason);

    [LoggerMessage(EventId = 15, Level = LogLevel.Error, Message = "Forwarding message {SequenceNumber} of {Entity} to {Destination} failed unexpectedly.")]
    public static partial void ForwardingThrew(ILogger logger, Exception exception, long sequenceNumber, LogText entity, LogText destination);

    // bench/Footprint reads the number from this text.
    [LoggerMessage(EventId = 16, Level = LogLevel.Information, Message = "Gave memory back after a load peak, which stopped the server for {Milliseconds:0.0} ms.")]
    public static partial void MemoryGivenBack(ILogger logger, double milliseconds);

    [LoggerMessage(EventId = 17, Level = LogLevel.Error, Message = "A timer of the broker had no memory for its work. It tries again in a second.")]
    public static partial void TimerFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 18, Level = LogLevel.Error, Message = "Forwarding the messages of {Entity} stopped because there was no memory. It tries again in a second.")]
    public static partial void ForwarderFailed(ILogger logger, Exception exception, LogText entity);

    [LoggerMessage(EventId = 19, Level = LogLevel.Error, Message = "There was no memory to return message {SequenceNumber} to {Entity} after it could not be forwarded. The server tries again in a second.")]
    public static partial void ReturningFailed(ILogger logger, Exception exception, long sequenceNumber, LogText entity);

    [LoggerMessage(EventId = 20, Level = LogLevel.Error, Message = "There was no memory to end the wait for a session of {Entity}. The server tries again in a second.")]
    public static partial void EndingWaitFailed(ILogger logger, Exception exception, LogText entity);
}
