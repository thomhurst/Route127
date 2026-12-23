using System.Runtime.CompilerServices;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class ExpiryTrackerTests
{
    private const long Start = 1_000_000_000;
    private const int Maximum = 256;

    private readonly MessageStore _store = new(TestSize.Create());
    private readonly EncodedMessage _message = TestMessages.CreateText();
    private readonly ExpiryTracker _tracker;

    public ExpiryTrackerTests() => _tracker = new ExpiryTracker(number => _store.TryGetState(number, out _));

    [Test]
    [Arguments(-1, false)]
    [Arguments(0, true)]
    [Arguments(1, true)]
    public async Task Message_is_due_from_its_deadline_on(long ticksAfterDeadline, bool isDue)
    {
        var number = Add(Start);

        long[] expected = isDue ? [number] : [];
        await Assert.That(TakeDue(Start + ticksAfterDeadline).SequenceEqual(expected)).IsTrue();
        await Assert.That(_tracker.GetNextTicks()).IsEqualTo(isDue ? ExpiryTime.Never : Start);
    }

    [Test]
    public async Task Earliest_deadline_comes_first_in_any_order_of_adding()
    {
        var late = Add(Start + 2);
        var early = Add(Start);
        var middle = Add(Start + 1);

        await Assert.That(_tracker.GetNextTicks()).IsEqualTo(Start);
        await Assert.That(TakeDue(Start + 1).SequenceEqual([early, middle])).IsTrue();
        await Assert.That(_tracker.GetNextTicks()).IsEqualTo(Start + 2);
        await Assert.That(TakeDue(Start + 2).SequenceEqual([late])).IsTrue();
    }

    [Test]
    public async Task Equal_deadlines_are_all_taken_in_message_order_over_several_calls()
    {
        var numbers = Enumerable.Range(0, 10).Select(_ => Add(Start)).ToArray();

        var calls = new[] { TakeDue(Start, 4), TakeDue(Start, 4), TakeDue(Start, 4), TakeDue(Start, 4) };

        await Assert.That(calls.Select(call => call.Length).SequenceEqual([4, 4, 2, 0])).IsTrue();
        await Assert.That(calls.SelectMany(call => call).SequenceEqual(numbers)).IsTrue();
    }

    [Test]
    public async Task Message_that_never_expires_adds_nothing()
    {
        Add(ExpiryTime.Never);
        await Assert.That(_tracker.EntryCount).IsEqualTo(0);

        // Its removal must not count as a stale entry either.
        var number = Add(Start);
        Remove(1, ExpiryTime.Never);
        await Assert.That(TakeDue(Start).SequenceEqual([number])).IsTrue();
    }

    [Test]
    public async Task Removed_message_is_skipped()
    {
        var removed = Add(Start);
        var kept = Add(Start + 1);
        Remove(removed, Start);

        await Assert.That(_tracker.GetNextTicks()).IsEqualTo(Start + 1);
        await Assert.That(TakeDue(Start + 1).SequenceEqual([kept])).IsTrue();
    }

    [Test]
    public async Task Removed_message_is_skipped_when_a_later_one_has_its_slot()
    {
        var removed = Add(Start);
        ref var slot = ref _store[removed];
        Remove(removed, Start);

        // The store uses the memory of its first segment again. Only the last message stays, in the slot of the removed one.
        long later;
        while ((later = _store.Add(_message, 0, StoredState.Ready)) != removed + MessageSegment.SlotCount)
        {
            _store.Remove(later);
        }

        var isSameSlot = Unsafe.AreSame(ref slot, ref _store[later]);
        _tracker.Add(later, Start + 1);

        await Assert.That(isSameSlot).IsTrue();
        await Assert.That(TakeDue(Start)).IsEmpty();
        await Assert.That(TakeDue(Start + 1).SequenceEqual([later])).IsTrue();
    }

    [Test]
    public async Task Taken_message_that_stays_in_the_store_can_be_removed_later()
    {
        // As with locked messages: their deadlines pass, and they are settled afterwards.
        var numbers = Enumerable.Range(0, 1_000).Select(_ => Add(Start)).ToArray();
        var kept = Add(Start + 1);
        while (TakeDue(Start).Length > 0)
        {
        }

        foreach (var number in numbers)
        {
            Remove(number, Start);
        }

        await Assert.That(TakeDue(Start + 1).SequenceEqual([kept])).IsTrue();
    }

    [Test]
    [Arguments(1)]
    [Arguments(100_000)]
    public async Task Removed_messages_with_long_deadlines_do_not_stay_in_the_heap(int backlog)
    {
        const int Messages = 100_000;
        var deadline = Start + TimeSpan.FromDays(100).Ticks;
        var peak = 0;
        for (var sent = 0; sent < Messages; sent += backlog)
        {
            var first = Add(deadline);
            for (var i = 1; i < backlog; i++)
            {
                Add(deadline);
            }

            peak = Math.Max(peak, _tracker.Capacity);
            for (var number = first; number < first + backlog; number++)
            {
                Remove(number, deadline);
            }
        }

        await Assert.That(_tracker.EntryCount).IsLessThanOrEqualTo(ExpiryTracker.MinimumEntries);
        await Assert.That(peak).IsGreaterThanOrEqualTo(backlog);
        await Assert.That(_tracker.Capacity).IsLessThanOrEqualTo(2048);
        await Assert.That(_tracker.GetNextTicks()).IsEqualTo(ExpiryTime.Never);
        await Assert.That(_tracker.EntryCount).IsEqualTo(0);
    }

    [Test]
    public async Task Memory_is_released_when_messages_expire()
    {
        for (var i = 0; i < 100_000; i++)
        {
            Add(Start);
        }

        int count;
        do
        {
            var taken = TakeDue(Start);
            count = taken.Length;
            foreach (var number in taken)
            {
                Remove(number, Start);
            }
        }
        while (count == Maximum);

        await Assert.That(_store.Count).IsEqualTo(0);
        await Assert.That(_tracker.EntryCount).IsEqualTo(0);
        await Assert.That(_tracker.Capacity).IsLessThanOrEqualTo(2048);
    }

    [Test]
    public async Task Memory_is_released_when_taken_messages_stay_in_the_store()
    {
        const int Messages = 100_000;
        const int Removed = 60_000;
        for (var i = 0; i < Messages; i++)
        {
            Add(Start);
        }

        // Dropping the stale entries leaves the memory of the peak in the second heap.
        for (var number = 1; number <= Removed; number++)
        {
            Remove(number, Start);
        }

        // No removal is reported from here on, so only taking can release the memory of both heaps.
        var taken = 0;
        int count;
        do
        {
            count = TakeDue(Start).Length;
            taken += count;
        }
        while (count == Maximum);

        await Assert.That(taken).IsEqualTo(Messages - Removed);
        await Assert.That(_tracker.Capacity).IsLessThanOrEqualTo(2048);
    }

    [Test]
    public async Task Adding_and_removing_allocate_nothing_when_messages_come_and_go()
    {
        const int Messages = 100_000;
        const int Backlog = 100;
        var numbers = new Queue<long>();
        Run(1_000);

        var before = GC.GetAllocatedBytesForCurrentThread();
        Run(Messages);

        // The counter sometimes jumps once while other tests run, as in StoreMemoryTests. An allocation for each message would
        // be at least 24 bytes.
        var perMessage = (double)(GC.GetAllocatedBytesForCurrentThread() - before) / Messages;
        await Assert.That(perMessage).IsLessThan(1);

        void Run(int count)
        {
            for (var i = 0; i < count; i++)
            {
                numbers.Enqueue(Add(Start));
                if (numbers.Count > Backlog)
                {
                    Remove(numbers.Dequeue(), Start);
                }
            }
        }
    }

    [Test]
    [Arguments(1, 50)]
    [Arguments(2, 55)]
    [Arguments(3, 60)]
    public async Task Random_operations_give_the_same_answers_as_a_simple_list(int seed, int addPercentage)
    {
        // The seed makes a failure repeatable.
        var random = new Random(seed);
        var stored = new List<(long Number, long Deadline)>();
        var pending = new List<(long Number, long Deadline)>();
        var now = Start;
        var takenCount = 0;
        var skippedCount = 0;
        var scanCount = 0;

        for (var step = 0; step < 20_000; step++)
        {
            now += random.Next(3);
            if (random.Next(100) < addPercentage)
            {
                var deadline = random.Next(10) == 0 ? ExpiryTime.Never : now + random.Next(2_000);
                var added = (Add(deadline), deadline);
                stored.Add(added);
                if (deadline != ExpiryTime.Never)
                {
                    pending.Add(added);
                }
            }
            else if (random.Next(10) > 0)
            {
                if (stored.Count > 0)
                {
                    var index = random.Next(stored.Count);
                    var removed = stored[index];
                    stored.RemoveAt(index);
                    skippedCount += pending.Remove(removed) ? 1 : 0;
                    var entryCount = _tracker.EntryCount;
                    Remove(removed.Number, removed.Deadline);
                    scanCount += _tracker.EntryCount < entryCount ? 1 : 0;
                }
            }
            else
            {
                // Some of the taken messages stay in the store, as locked ones do.
                var maximum = random.Next(1, 20);
                var expected = pending.Where(entry => entry.Deadline <= now)
                    .OrderBy(entry => entry.Deadline).ThenBy(entry => entry.Number).Take(maximum).ToArray();
                var taken = TakeDue(now, maximum);
                await Assert.That(taken.SequenceEqual(expected.Select(entry => entry.Number))).IsTrue();
                takenCount += taken.Length;
                foreach (var entry in expected)
                {
                    pending.Remove(entry);
                    if (random.Next(2) == 0)
                    {
                        stored.Remove(entry);
                        Remove(entry.Number, entry.Deadline);
                    }
                }
            }

            var stale = _tracker.EntryCount - pending.Count;
            await Assert.That(stale).IsBetween(0, Math.Max(ExpiryTracker.MinimumEntries, _tracker.EntryCount / 2));

            // Not in every step, because reading the deadline drops stale entries.
            if (random.Next(20) == 0)
            {
                await Assert.That(_tracker.GetNextTicks())
                    .IsEqualTo(pending.Count == 0 ? ExpiryTime.Never : pending.Min(entry => entry.Deadline));
            }
        }

        // Each of these has to occur often, or the sequence proves nothing about it.
        await Assert.That(takenCount).IsGreaterThan(100);
        await Assert.That(skippedCount).IsGreaterThan(100);
        await Assert.That(scanCount).IsGreaterThan(10);
    }

    private long Add(long expiryTicks)
    {
        var number = _store.Add(_message, 0, StoredState.Ready);
        _tracker.Add(number, expiryTicks);
        return number;
    }

    private void Remove(long number, long expiryTicks)
    {
        _store.Remove(number);
        _tracker.OnRemoved(expiryTicks);
    }

    private long[] TakeDue(long nowTicks, int maximum = Maximum)
    {
        var numbers = new long[maximum];
        return numbers[.._tracker.TakeDue(nowTicks, numbers)];
    }
}
