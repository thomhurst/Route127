namespace Route127.Testing;

/// <summary>A thread-safe list of recorded calls.</summary>
internal sealed class Recording<T>
{
    private readonly Lock _lock = new();
    private readonly List<T> _items = [];

    public void Add(T item)
    {
        lock (_lock)
        {
            _items.Add(item);
        }
    }

    /// <summary>Returns a copy, so a test can enumerate it while calls continue.</summary>
    public IReadOnlyList<T> ToSnapshot()
    {
        lock (_lock)
        {
            return [.. _items];
        }
    }
}
