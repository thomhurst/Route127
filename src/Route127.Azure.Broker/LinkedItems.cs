namespace Route127.Azure.Broker;

/// <summary>The neighbours of an item in one <see cref="LinkedItems{T, TLinks}"/>. A field of the item itself.</summary>
internal struct Links<T>
    where T : class
{
    public T? Previous;
    public T? Next;
    public bool IsLinked;
}

/// <summary>Finds the links that an item has for one kind of list, so that it can be in lists of several kinds.</summary>
internal interface ILinks<T>
    where T : class
{
    static abstract ref Links<T> Of(T item);
}

/// <summary>
/// A list through the items themselves, so that adding and removing neither allocate nor search. Not thread-safe: used under the
/// entity lock. A struct that changes, so keep it in a field that is not read-only.
/// </summary>
internal struct LinkedItems<T, TLinks>
    where T : class
    where TLinks : ILinks<T>
{
    public T? First { get; private set; }

    public T? Last { get; private set; }

    public void AddLast(T item) => InsertBefore(null, item);

    /// <summary>Adds an item before another one, or at the end when that is null. The item must not be in a list of this kind.</summary>
    public void InsertBefore(T? next, T item)
    {
        ref var links = ref TLinks.Of(item);
        var previous = next is null ? Last : TLinks.Of(next).Previous;
        links = new Links<T> { Previous = previous, Next = next, IsLinked = true };
        if (previous is null)
        {
            First = item;
        }
        else
        {
            TLinks.Of(previous).Next = item;
        }

        if (next is null)
        {
            Last = item;
        }
        else
        {
            TLinks.Of(next).Previous = item;
        }
    }

    /// <summary>Removes an item that is in this list.</summary>
    public void Remove(T item)
    {
        ref var links = ref TLinks.Of(item);
        if (links.Previous is null)
        {
            First = links.Next;
        }
        else
        {
            TLinks.Of(links.Previous).Next = links.Next;
        }

        if (links.Next is null)
        {
            Last = links.Previous;
        }
        else
        {
            TLinks.Of(links.Next).Previous = links.Previous;
        }

        links = default;
    }
}
