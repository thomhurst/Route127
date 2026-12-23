using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The deadlines of messages with the time-to-live of the entity, which need no heap. <see cref="ExpiryTrackerTests"/> has the heap.
/// </summary>
public class MessageDeadlinesTests
{
    private const long Start = 1_000_000_000;

    private readonly MessageStore _store = new(TestSize.Create());
    private readonly EncodedMessage _message = TestMessages.CreateText();
    private readonly MessageDeadlines _deadlines;

    public MessageDeadlinesTests() => _deadlines = new MessageDeadlines(_store);

    [Test]
    public async Task Deadlines_in_order_need_no_entries()
    {
        var numbers = Enumerable.Range(0, 5_000).Select(i => Add(Start + (i / 3))).ToArray();

        await Assert.That(_deadlines.OrderedCount).IsEqualTo(5_000);
        await Assert.That(_deadlines.Capacity).IsEqualTo(0);
        await Assert.That(_deadlines.GetNextTicks()).IsEqualTo(Start);
        await Assert.That(TakeDue(Start + 5_000, 6_000).SequenceEqual(numbers)).IsTrue();
        await Assert.That(_deadlines.GetNextTicks()).IsEqualTo(ExpiryTime.Never);
    }

    [Test]
    public async Task Equal_deadlines_are_taken_in_message_order_from_both_places()
    {
        var first = Add(Start);
        var second = Add(Start, isOfEntity: false);
        var third = Add(Start);
        var fourth = Add(Start, isOfEntity: false);

        await Assert.That((_deadlines.OrderedCount, _deadlines.EntryCount)).IsEqualTo((2L, 2));
        await Assert.That(TakeDue(Start, 3).SequenceEqual([first, second, third])).IsTrue();
        await Assert.That(TakeDue(Start, 3).SequenceEqual([fourth])).IsTrue();
    }

    [Test]
    public async Task Earlier_deadline_than_that_of_the_message_before_uses_the_heap_until_the_order_is_back()
    {
        var late = Add(Start + 10);
        var early = Add(Start);
        var next = Add(Start + 11);

        await Assert.That((_deadlines.OrderedCount, _deadlines.EntryCount)).IsEqualTo((2L, 1));
        await Assert.That(TakeDue(Start + 11, 5).SequenceEqual([early, late, next])).IsTrue();

        // Without a marked message there is no order to keep, so the clock can have gone back by any time.
        Add(Start);
        await Assert.That((_deadlines.OrderedCount, _deadlines.EntryCount)).IsEqualTo((1L, 0));
    }

    [Test]
    public async Task Taken_message_that_stays_in_the_store_is_not_taken_again()
    {
        var taken = Add(Start);
        var kept = Add(Start + 1);
        await Assert.That(TakeDue(Start, 5).SequenceEqual([taken])).IsTrue();

        Remove(taken, Start);

        await Assert.That(_deadlines.OrderedCount).IsEqualTo(1);
        await Assert.That(TakeDue(Start + 1, 5).SequenceEqual([kept])).IsTrue();
    }

    [Test]
    public async Task Marked_record_that_is_added_to_another_store_is_not_marked_there()
    {
        var number = Add(Start);
        var other = new MessageStore(TestSize.Create());

        var copy = other.Add(_store[number], StoredState.Ready);

        await Assert.That(_store[number].HasOrderedDeadline).IsTrue();
        await Assert.That(other[copy].HasOrderedDeadline).IsFalse();
    }

    [Test]
    public async Task Replaced_message_keeps_its_deadline()
    {
        var number = Add(Start);

        _store.Replace(number, TestMessages.CreateText());

        await Assert.That(_store[number].HasOrderedDeadline).IsTrue();
        await Assert.That(TakeDue(Start, 5).SequenceEqual([number])).IsTrue();
    }

    [Test]
    public async Task Removing_messages_that_were_taken_does_not_lose_deadlines_in_the_heap()
    {
        const int Count = 10_000;
        for (var i = 0; i < Count; i++)
        {
            Add(Start);
        }

        var taken = TakeDue(Start, Count);

        // More than the heap keeps without looking for stale entries.
        var others = Enumerable.Range(1, ExpiryTracker.MinimumEntries * 2).Select(i => Add(Start + i, isOfEntity: false)).ToArray();
        foreach (var number in taken)
        {
            Remove(number, Start);
        }

        await Assert.That(taken.Length).IsEqualTo(Count);
        await Assert.That(_deadlines.EntryCount).IsEqualTo(others.Length);
        await Assert.That(TakeDue(Start + others.Length, Count).SequenceEqual(others)).IsTrue();
    }

    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    public async Task Random_operations_give_the_same_messages_and_times_as_a_heap_of_all_deadlines(int seed)
    {
        // The seed makes a failure repeatable.
        var random = new Random(seed);
        var heap = new ExpiryTracker(number => _store.TryGetState(number, out _));
        var stored = new List<(long Number, long Deadline)>();
        var now = Start;
        var timeToLive = 1_000;
        var takenCount = 0;
        var orderedPeak = 0L;
        var otherPeak = 0;

        for (var step = 0; step < 30_000; step++)
        {
            now += random.Next(3);
            if (random.Next(1_000) == 0)
            {
                timeToLive = random.Next(200, 2_000);
            }
            else if (random.Next(1_000) == 0)
            {
                now -= random.Next(500);
            }

            var action = random.Next(100);
            if (action < 60)
            {
                // Some never expire, some have a time-to-live of their own, and some senders read the clock before the last one did.
                var kind = random.Next(20);
                var deadline = kind == 0 ? ExpiryTime.Never : now + (kind == 1 ? random.Next(timeToLive) : timeToLive) - (kind == 2 ? 2 : 0);
                var number = Add(deadline, isOfEntity: kind != 1);
                heap.Add(number, deadline);
                stored.Add((number, deadline));
            }
            else if (action < 90)
            {
                // Mostly from the front, as receivers do.
                if (stored.Count > 0)
                {
                    RemoveAt(random.Next(4) == 0 ? random.Next(stored.Count) : 0);
                }
            }
            else
            {
                var maximum = random.Next(1, 20);
                var expected = new long[maximum];
                expected = expected[..heap.TakeDue(now, expected)];
                await Assert.That(TakeDue(now, maximum).SequenceEqual(expected)).IsTrue();
                takenCount += expected.Length;

                // The others stay in the store, as locked ones do.
                foreach (var number in expected.Where(_ => random.Next(2) == 0))
                {
                    RemoveAt(stored.FindIndex(entry => entry.Number == number));
                }
            }

            // Not in every step, because reading the deadline moves the cursor and drops stale entries.
            if (random.Next(10) == 0)
            {
                await Assert.That(_deadlines.GetNextTicks()).IsEqualTo(heap.GetNextTicks());
            }

            orderedPeak = Math.Max(orderedPeak, _deadlines.OrderedCount);
            otherPeak = Math.Max(otherPeak, _deadlines.EntryCount);
        }

        // Each of these has to occur often, or the sequence proves nothing about it.
        await Assert.That(takenCount).IsGreaterThan(100);
        await Assert.That(orderedPeak).IsGreaterThan(100);
        await Assert.That(otherPeak).IsGreaterThan(20);

        void RemoveAt(int index)
        {
            var (number, deadline) = stored[index];
            stored.RemoveAt(index);
            Remove(number, deadline);
            heap.OnRemoved(deadline);
        }
    }

    private long Add(long expiryTicks, bool isOfEntity = true)
    {
        var number = _store.Add(new StoredMessage(_message), StoredState.Ready, expiryTicks);
        _deadlines.Add(number, expiryTicks, isOfEntity);
        return number;
    }

    private void Remove(long number, long expiryTicks)
    {
        var wasOrdered = _store[number].HasOrderedDeadline;
        _store.Remove(number);
        _deadlines.OnRemoved(expiryTicks, wasOrdered);
    }

    private long[] TakeDue(long nowTicks, int maximum)
    {
        var numbers = new long[maximum];
        return numbers[.._deadlines.TakeDue(nowTicks, numbers)];
    }
}
