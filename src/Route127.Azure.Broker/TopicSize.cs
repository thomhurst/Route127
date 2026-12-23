namespace Route127.Azure.Broker;

/// <summary>
/// The encoded size of the messages that the subscriptions of one topic hold. A payload counts once, however many of them share
/// it.
/// </summary>
/// <remarks>Any thread can use it without a lock.</remarks>
internal sealed class TopicSize
{
    private long _bytes;

    public long Bytes => Interlocked.Read(ref _bytes);

    /// <summary>Counts bytes that are about to be stored, or returns false and counts nothing when they do not fit.</summary>
    public bool TryReserve(long bytes, long limit)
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

    /// <summary>Counts bytes that are stored whatever the limit is, because their message was accepted before.</summary>
    public void Add(long bytes) => Interlocked.Add(ref _bytes, bytes);

    public void Release(long bytes) => Interlocked.Add(ref _bytes, -bytes);
}

/// <summary>The part of a <see cref="TopicSize"/> that one send reserves, payload by payload, before it stores anything.</summary>
/// <remarks>
/// Reserving each payload when it is made limits the memory of a send that many rules change, also when several run at the same
/// time. The price is that a send can be refused because of the space of another one that is refused later.
/// </remarks>
internal struct TopicReservation(TopicSize size, long limit)
{
    private long _bytes;

    /// <summary>Reserves bytes, or returns false and reserves nothing when they do not fit.</summary>
    public bool TryAdd(long bytes)
    {
        if (!size.TryReserve(bytes, limit))
        {
            return false;
        }

        _bytes += bytes;

        return true;
    }

    /// <summary>Leaves the bytes to the payloads, which return them when their last record is gone.</summary>
    public void Commit() => _bytes = 0;

    /// <summary>Returns what was reserved and not committed.</summary>
    public void Release()
    {
        if (_bytes != 0)
        {
            size.Release(_bytes);
            _bytes = 0;
        }
    }
}

/// <summary>
/// A message that the records of several subscriptions can share, with its part of a <see cref="TopicSize"/>. That part ends when
/// the last record is gone.
/// </summary>
/// <remarks>
/// Any thread can use it without a lock. Each record holds it once. Creating it counts no bytes: they are reserved for a whole
/// send at once.
/// </remarks>
internal sealed class TopicPayload(TopicSize size, EncodedMessage message)
{
    private int _holders;

    public EncodedMessage Message { get; } = message;

    /// <summary>Adds a record. Once the payload is stored, only a caller whose own record holds it can do this.</summary>
    public TopicPayload Hold()
    {
        Interlocked.Increment(ref _holders);

        return this;
    }

    /// <summary>Removes a record.</summary>
    public void Release()
    {
        if (Interlocked.Decrement(ref _holders) == 0)
        {
            size.Release(Message.Bytes.Length);
        }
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

        size.Add(message.Bytes.Length);

        return new TopicPayload(size, message).Hold();
    }
}
