namespace Route127.Azure.Broker;

/// <summary>
/// The consumers that can receive a message now, in the order of their turns. Not thread-safe: every member is called under
/// the entity lock.
/// </summary>
/// <remarks>A linked list through the consumers themselves, so that changing it neither allocates nor searches.</remarks>
internal sealed class WaitingConsumers
{
    private Consumer? _last;

    /// <summary>The consumer whose turn it is, or null.</summary>
    public Consumer? First { get; private set; }

    /// <summary>Adds a consumer at the end. Does nothing when it is already waiting, so it keeps its turn.</summary>
    public void Add(Consumer consumer)
    {
        if (consumer.IsWaiting)
        {
            return;
        }

        consumer.IsWaiting = true;
        consumer.Previous = _last;
        if (_last is null)
        {
            First = consumer;
        }
        else
        {
            _last.Next = consumer;
        }

        _last = consumer;
    }

    /// <summary>Removes a consumer. Does nothing when it is not waiting.</summary>
    public void Remove(Consumer consumer)
    {
        if (!consumer.IsWaiting)
        {
            return;
        }

        if (consumer.Previous is null)
        {
            First = consumer.Next;
        }
        else
        {
            consumer.Previous.Next = consumer.Next;
        }

        if (consumer.Next is null)
        {
            _last = consumer.Previous;
        }
        else
        {
            consumer.Next.Previous = consumer.Previous;
        }

        consumer.Previous = null;
        consumer.Next = null;
        consumer.IsWaiting = false;
    }

    /// <summary>Ends the turn of a waiting consumer.</summary>
    public void MoveToEnd(Consumer consumer)
    {
        if (consumer.Next is not null)
        {
            Remove(consumer);
            Add(consumer);
        }
    }
}
