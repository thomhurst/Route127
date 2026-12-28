using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure.Broker;

/// <summary>
/// The encoded size of what one queue or topic holds, with its dead-letter subqueues and, for a topic, its subscriptions. A
/// payload that several subscriptions share counts once, but a large message counts again for each of its records: see
/// <see cref="EncodedMessage.RecordSize"/>. The state of sessions counts as well.
/// </summary>
/// <remarks>
/// Each change also goes to the <see cref="MemoryBudget"/> of the broker, together with the overhead of storing. Overhead does
/// not count towards the size of an entity. Any thread can use it without a lock.
/// The state of a session: https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions
/// </remarks>
internal sealed class EntitySize(MemoryBudget memory)
{
    private readonly LogLimit _fullLog = new(events: 1);
    private long _bytes;
    private long _pendingBytes;

    /// <summary>The budget of the broker.</summary>
    public MemoryBudget Memory { get; } = memory;

    public long Bytes => Interlocked.Read(ref _bytes);

    /// <summary>The part of <see cref="Bytes"/> that belongs to transactions that have not ended. Clients do not see it.</summary>
    public long PendingBytes => Interlocked.Read(ref _pendingBytes);

    /// <summary>Changes <see cref="PendingBytes"/>. The bytes themselves are reserved or released on their own.</summary>
    public void AddPending(long bytes) => Interlocked.Add(ref _pendingBytes, bytes);

    /// <summary>
    /// Counts bytes that are about to be stored, or counts nothing and returns the reason:
    /// <see cref="BrokerErrorCode.QuotaExceeded"/> when they do not fit in the entity, or
    /// that of <see cref="MemoryBudget.GetRefusal"/> when they do not fit in the budget of the broker.
    /// </summary>
    /// <param name="bytes">The encoded size. Negative when a message that is already counted becomes smaller.</param>
    /// <param name="overhead">The bytes of <see cref="MemoryOverhead"/>.</param>
    /// <param name="limit">The size limit of the entity.</param>
    /// <param name="credit">See <see cref="MemoryBudget.TryReserve(long, ForwardingCredit?)"/>. Does not count for the limit of the entity.</param>
    public BrokerError TryReserve(long bytes, long overhead, long limit, ForwardingCredit? credit = null)
    {
        // Overhead alone, or fewer bytes, always fit in the entity, also when it is over its limit.
        if (bytes > 0)
        {
            if (!TryCount(bytes, limit))
            {
                return new BrokerError(BrokerErrorCode.QuotaExceeded);
            }
        }
        else if (bytes < 0)
        {
            Interlocked.Add(ref _bytes, bytes);
        }

        if (bytes + overhead <= 0)
        {
            // Frees memory, so it is not refused when the budget is used.
            Memory.Add(bytes + overhead);

            return default;
        }

        if (Memory.TryReserve(bytes + overhead, credit))
        {
            return default;
        }

        Interlocked.Add(ref _bytes, -bytes);

        return Memory.GetRefusal(bytes + overhead, credit);
    }

    /// <summary>Counts bytes that are stored whatever the limits are, because their message was accepted before.</summary>
    public void Add(long bytes, long overhead)
    {
        if (bytes != 0)
        {
            Interlocked.Add(ref _bytes, bytes);
        }

        Memory.Add(bytes + overhead);
    }

    /// <summary>
    /// The same as <see cref="Add"/>, and leaves room to forward messages that take more than before: see
    /// <see cref="MemoryBudget.AddGrowth"/>.
    /// </summary>
    public void AddGrowth(long bytes, long overhead, long growth)
    {
        if (bytes != 0)
        {
            Interlocked.Add(ref _bytes, bytes);
        }

        Memory.AddGrowth(bytes + overhead, growth);
    }

    /// <summary>Stops counting bytes that were reserved or added.</summary>
    public void Release(long bytes, long overhead) => Add(-bytes, -overhead);

    /// <summary>
    /// Counts a send that ends with this error. When the entity is full, it logs that: the first time, and then at most once in
    /// <see cref="LogLimit.Interval"/>. Called without a lock, once for each send, when it no longer tries again.
    /// </summary>
    /// <param name="code">The error, or success.</param>
    /// <param name="path">The path of the queue or topic.</param>
    /// <param name="limit">The size limit of the entity.</param>
    /// <param name="connectionClock">The connection clock.</param>
    /// <param name="logger">Gets the warning.</param>
    public void RecordRefusal(BrokerErrorCode code, string path, long limit, TimeProvider connectionClock, ILogger logger)
    {
        Memory.RecordRefusal(code);
        if (code == BrokerErrorCode.QuotaExceeded && _fullLog.TryTake(connectionClock, out var unlogged))
        {
            BrokerLog.EntityFull(logger, path, limit, unlogged);
        }
    }

    private bool TryCount(long bytes, long limit)
    {
        var current = Bytes;
        while (bytes <= limit - current)
        {
            var found = Interlocked.CompareExchange(ref _bytes, current + bytes, current);
            if (found == current)
            {
                return true;
            }

            current = found;
        }

        return false;
    }
}

/// <summary>The part of an <see cref="EntitySize"/> that one send to a topic reserves before it stores anything.</summary>
/// <remarks>
/// A payload that is made for a copy, with the changes of a rule or a dead-letter reason, is reserved as soon as it exists. That
/// limits the memory of a send that many rules change, also when several run at the same time. The rest needs no new memory before
/// it is stored, so one step at the end reserves it. The price of reserving first is that a send can be refused because of the
/// space of another one that is refused later.
/// Scheduled messages that become active were accepted before, so nothing is refused for them, and what they need more is counted
/// in one step at the end. See <see cref="ForAccepted"/>.
/// </remarks>
internal struct TopicReservation(EntitySize size, long limit, ForwardingCredit? credit = null)
{
    private long _bytes;
    private long _overhead;

    // What TryAddPending still has to reserve.
    private long _pendingBytes;
    private long _pendingOverhead;

    /// <summary>The credit after what is reserved here, or null when the message was not forwarded.</summary>
    public readonly ForwardingCredit? Credit => credit?.Use(_bytes + _overhead);

    // What the accepted messages are counted for, without what their copies use so far. Negative when the copies need more.
    private long _heldBytes;
    private long _heldOverhead;

    /// <summary>Whether the messages were accepted before, so that their copies are stored whatever the limits are.</summary>
    public bool IsAccepted { get; private init; }

    /// <summary>The reason why something did not fit.</summary>
    public BrokerError Error { get; private set; }

    /// <summary>
    /// Creates the reservation for messages that the topic already holds. Their copies take over what is counted for them, and
    /// <see cref="Commit"/> adds only what is missing. In this way the bytes of a message never count twice, and never stop counting.
    /// </summary>
    public static TopicReservation ForAccepted(EntitySize size, long bytes, long overhead) =>
        new(size, long.MaxValue) { IsAccepted = true, _heldBytes = bytes, _heldOverhead = overhead };

    /// <summary>Reserves bytes, or returns false and reserves nothing when they do not fit.</summary>
    public bool TryAdd(long bytes, long overhead)
    {
        if (IsAccepted)
        {
            _heldBytes -= bytes;
            _heldOverhead -= overhead;
        }
        else
        {
            Error = size.TryReserve(bytes, overhead, limit, Credit);
            if (!Error.IsSuccess)
            {
                return false;
            }
        }

        _bytes += bytes;
        _overhead += overhead;

        return true;
    }

    /// <summary>
    /// Remembers what a record or a payload takes, for <see cref="TryAddPending"/>. Not for a payload that was
    /// made for a copy, because its memory is in use already.
    /// </summary>
    public void AddPending(long bytes, long overhead)
    {
        _pendingBytes += bytes;
        _pendingOverhead += overhead;
    }

    /// <summary>Reserves everything that is pending in one step, or returns false when it does not fit.</summary>
    public bool TryAddPending()
    {
        var bytes = _pendingBytes;
        var overhead = _pendingOverhead;
        _pendingBytes = _pendingOverhead = 0;

        return (bytes | overhead) == 0 || TryAdd(bytes, overhead);
    }

    /// <summary>
    /// Leaves the bytes to the payloads and records, which return them when they are gone. What accepted messages held and no
    /// copy uses is returned here, and what the copies need more is added.
    /// </summary>
    public void Commit()
    {
        _bytes = _overhead = 0;
        var growth = -(_heldBytes + _heldOverhead);
        if (growth > 0)
        {
            size.AddGrowth(-_heldBytes, -_heldOverhead, growth);
            _heldBytes = _heldOverhead = 0;
        }

        Release();
    }

    /// <summary>Returns what was reserved and not committed, and forgets what is pending, so that another try can start.</summary>
    public void Release()
    {
        _pendingBytes = _pendingOverhead = 0;
        var bytes = _bytes + _heldBytes;
        var overhead = _overhead + _heldOverhead;
        if ((bytes | overhead) != 0)
        {
            size.Release(bytes, overhead);
            _bytes = _overhead = _heldBytes = _heldOverhead = 0;
        }
    }
}

/// <summary>
/// A message that the records of several subscriptions can share, with its part of an <see cref="EntitySize"/>. That part ends when
/// the last record is gone.
/// </summary>
/// <remarks>
/// Any thread can use it without a lock. Each record holds it once. Creating it counts no bytes: a send reserves them before.
/// </remarks>
internal sealed class TopicPayload(EntitySize size, EncodedMessage message)
{
    private int _holders;
    private bool _holdsChunks;

    public EncodedMessage Message { get; } = message;

    /// <summary>
    /// What goes back to the memory budget when the last record is gone. Without the chunks of a large message, because a copy with
    /// other properties, or the entity to which it is forwarded, can still hold them.
    /// </summary>
    public long ChargedBytes => Message.Bytes.Length + MemoryOverhead.Payload;

    /// <summary>Whether several records hold it at this moment.</summary>
    public bool IsShared => Volatile.Read(ref _holders) > 1;

    /// <summary>Adds a record. Once the payload is stored, only a caller whose own record holds it can do this.</summary>
    public TopicPayload Hold()
    {
        Interlocked.Increment(ref _holders);

        return this;
    }

    /// <summary>Removes a record.</summary>
    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) != 0)
        {
            return;
        }

        if (Message.Chunks is not { } chunks)
        {
            size.Release(Message.Bytes.Length, MemoryOverhead.Payload);
            return;
        }

        size.Release(Message.Length, MemoryOverhead.Payload + Message.GetChunkOverhead(withChunks: false));
        chunks.Release(size.Memory);
    }

    /// <summary>
    /// Whether <see cref="HoldChunks"/> must follow. That is before the first record is stored, and not before, because a send that is
    /// refused drops its payloads without releasing them.
    /// </summary>
    public bool MustHoldChunks => !_holdsChunks && Message.Chunks is not null;

    /// <inheritdoc cref="MessageChunks.Hold"/>
    public void HoldChunks(bool isReserved)
    {
        _holdsChunks = true;
        Message.HoldChunks(size.Memory, isReserved);
    }

    /// <summary>
    /// Returns the payload for another record with this message or with a changed one, which counts as new. That record holds it.
    /// </summary>
    public TopicPayload HoldFor(EncodedMessage message)
    {
        if (ReferenceEquals(message, Message))
        {
            return Hold();
        }

        // Before it is counted, because this can fail for lack of memory.
        var payload = new TopicPayload(size, message);

        // The record that holds this payload now lets go of it afterwards. When another record does that at this moment, the growth is
        // more than what is added, which only leaves more room.
        var charged = message.Bytes.Length + MemoryOverhead.Payload;
        size.AddGrowth(
            message.Length, MemoryOverhead.Payload + message.GetChunkOverhead(withChunks: false),
            growth: charged - (IsShared ? 0 : ChargedBytes));
        payload.Hold();
        if (payload.MustHoldChunks)
        {
            // This payload holds them too, so they are counted.
            payload.HoldChunks(isReserved: false);
        }

        return payload;
    }
}
