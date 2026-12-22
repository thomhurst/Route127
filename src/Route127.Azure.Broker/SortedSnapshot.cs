using System.Collections.Concurrent;

namespace Route127.Azure.Broker;

/// <summary>
/// The values of a dictionary sorted by key, kept until the dictionary changes. Clients read a list page by page, and must not
/// cause a sort of all entities for each page.
/// </summary>
/// <remarks>
/// Built by the first reader after a change, not by the change, so that creating many entities does not copy the list each
/// time. Any thread can read. Changes only under the namespace lock.
/// </remarks>
internal sealed class SortedSnapshot<T>(ConcurrentDictionary<string, T> source)
{
    private volatile Snapshot? _current;
    private int _version;

    /// <summary>Returns the values, sorted by name without regard to case. Takes no namespace lock.</summary>
    public IReadOnlyList<T> Get()
    {
        // The version is read before the values. When a change comes in between or later, the snapshot has an old version, so
        // the next reader does not use it.
        var version = Volatile.Read(ref _version);
        if (_current is { } current && current.Version == version)
        {
            return current.Values;
        }

        var entries = source.ToArray();
        Array.Sort(entries, (left, right) => StringComparer.OrdinalIgnoreCase.Compare(left.Key, right.Key));
        var values = Array.ConvertAll(entries, entry => entry.Value);
        _current = new Snapshot(version, values);

        return values;
    }

    /// <summary>Must follow every change of the dictionary. Called under the namespace lock.</summary>
    public void Invalidate()
    {
        Interlocked.Increment(ref _version);

        // Do not keep deleted entities in memory until the next list.
        _current = null;
    }

    private sealed record Snapshot(int Version, T[] Values);
}
