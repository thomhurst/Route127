using System.Diagnostics.CodeAnalysis;
using System.Numerics;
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

    /// <summary>Makes sure that more values can be added to a set without new memory.</summary>
    public static void Ensure<T>(HashSet<T> values, int added)
    {
        if (values.Count + added > values.Capacity)
        {
            AllocationFaults.BeforeAllocation();
            var count = (int)BitOperations.RoundUpToPowerOf2((uint)(values.Count + added));
            values.EnsureCapacity(Math.Max(count, 2 * values.Capacity));
        }
    }

    /// <summary>Makes sure that more items can be added to a queue without new memory.</summary>
    public static void Ensure<T>(Queue<T> items, int added = 1)
    {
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

    /// <summary>Gives the memory of an empty queue back, if that is possible.</summary>
    public static void Trim<T>(Queue<T> items)
    {
        try
        {
            AllocationFaults.BeforeAllocation();
            items.TrimExcess();
        }
        catch (OutOfMemoryException)
        {
            // The queue keeps it.
        }
    }
}
