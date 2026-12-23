using System.Diagnostics.CodeAnalysis;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// Gets the memory of a collection before a change that must not fail half-way. The collection then grows as it does by itself.
/// </summary>
internal static class Room
{
    /// <summary>Makes sure that a dictionary can have a number of entries without new memory.</summary>
    public static void Ensure<TKey, TValue>(Dictionary<TKey, TValue> entries, int count)
        where TKey : notnull
    {
        if (count > entries.Capacity)
        {
            AllocationFaults.BeforeAllocation();

            // EnsureCapacity alone would grow it only by a little, again and again.
            entries.EnsureCapacity(Math.Max(count, 2 * entries.Capacity));
        }
    }

    /// <summary>Makes sure that a list exists and that more items can be added without new memory.</summary>
    public static void Ensure<T>([NotNull] ref List<T>? items, int added = 1)
    {
        if (items is null)
        {
            AllocationFaults.BeforeAllocation();
            items = [];
        }

        if (items.Count + added > items.Capacity)
        {
            AllocationFaults.BeforeAllocation();
            items.EnsureCapacity(items.Count + added);
        }
    }

    /// <summary>
    /// Makes a dictionary smaller. When there is no memory for that, it stays as it is, because the caller is in the middle of a change.
    /// </summary>
    public static void Trim<TKey, TValue>(Dictionary<TKey, TValue> entries, int capacity)
        where TKey : notnull
    {
        try
        {
            AllocationFaults.BeforeAllocation();
            entries.TrimExcess(capacity);
        }
        catch (OutOfMemoryException)
        {
            // The next change tries again.
        }
    }
}
