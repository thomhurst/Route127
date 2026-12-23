using System.Globalization;

namespace Route127.Azure.Broker.Tests;

public class DedupIndexTests
{
    private const long Start = 1_000_000_000;

    private static readonly TimeSpan Window = TimeSpan.FromSeconds(20);

    [Test]
    [Arguments(-1, true)]
    [Arguments(0, false)]
    [Arguments(1, false)]
    public async Task Id_is_a_duplicate_until_the_window_ends(long ticksAfterEnd, bool isDuplicate)
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));

        await Assert.That(index.Add("a", Start)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("a", Start + Window.Ticks + ticksAfterEnd))
            .IsEqualTo(isDuplicate ? DedupResult.Duplicate : DedupResult.Added);
    }

    [Test]
    public async Task Lookup_finds_an_id_until_its_window_ends_and_changes_nothing()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        var size = index.SizeInBytes;

        await Assert.That(index.Contains("a", Start + Window.Ticks - 1)).IsTrue();
        await Assert.That(index.Contains("A", Start)).IsFalse();
        await Assert.That(index.Contains("b", Start)).IsFalse();
        await Assert.That(index.Contains("a", Start + Window.Ticks)).IsFalse();
        await Assert.That(index.Count).IsEqualTo(1);
        await Assert.That(index.SizeInBytes).IsEqualTo(size);

        // An id that a shorter window no longer covers does not come back with a longer one.
        index.SetWindow(Window / 2, Start + (Window.Ticks / 2));
        index.SetWindow(Window, Start + (Window.Ticks / 2));
        await Assert.That(index.Contains("a", Start + (Window.Ticks / 2))).IsFalse();
    }

    [Test]
    public async Task Duplicate_does_not_restart_the_window()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);

        await Assert.That(index.Add("a", Start + Window.Ticks - 1)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("a", Start + Window.Ticks)).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Ids_that_differ_only_in_case_are_different()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));

        await Assert.That(index.Add("order", Start)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("ORDER", Start)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("order", Start)).IsEqualTo(DedupResult.Duplicate);
    }

    [Test]
    [Arguments("a")]
    [Arguments("b")]
    [Arguments("c")]
    public async Task Id_added_again_survives_the_removal_of_its_old_entry(string again)
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        index.Add("b", Start + 1);
        index.Add("c", Start + 2);
        var size = index.SizeInBytes;
        var now = Start + 2 + Window.Ticks;

        await Assert.That(index.Add(again, now)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.SizeInBytes).IsEqualTo(size);
        await Assert.That(index.NextExpiryTicks!.Value).IsLessThanOrEqualTo(now);

        await Assert.That(index.RemoveExpired(now, 10)).IsEqualTo(2);
        await Assert.That(index.Count).IsEqualTo(1);
        await Assert.That(index.NextExpiryTicks).IsEqualTo(now + Window.Ticks);
        await Assert.That(index.Add(again, now + Window.Ticks - 1)).IsEqualTo(DedupResult.Duplicate);
    }

    [Test]
    public async Task Undone_id_is_free_again()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("before", Start);
        var size = index.SizeInBytes;

        var position = index.NextPosition;
        index.Add("a", Start);
        index.Undo(position);

        await Assert.That(index.SizeInBytes).IsEqualTo(size);
        await Assert.That(index.Add("before", Start)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("a", Start)).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Undone_batch_keeps_the_entry_that_one_of_its_messages_duplicated()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("before", Start);
        var size = index.SizeInBytes;

        var position = index.NextPosition;
        var results = new[] { "a", "before", "b", "a", "c" }.Select(id => index.Add(id, Start + 1)).ToArray();
        await Assert.That(results.SequenceEqual(
        [
            DedupResult.Added, DedupResult.Duplicate, DedupResult.Added, DedupResult.Duplicate, DedupResult.Added,
        ])).IsTrue();

        index.Undo(position);

        await Assert.That(index.Count).IsEqualTo(1);
        await Assert.That(index.SizeInBytes).IsEqualTo(size);
        await Assert.That(index.Add("before", Start + 1)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.NextExpiryTicks).IsEqualTo(Start + Window.Ticks);
    }

    [Test]
    public async Task Undo_of_an_id_that_replaced_an_expired_one_frees_it()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        index.Add("b", Start);
        var now = Start + Window.Ticks;

        var position = index.NextPosition;
        index.Add("b", now);
        index.Undo(position);
        await Assert.That(index.Count).IsEqualTo(1);

        index.RemoveExpired(now, 10);
        await Assert.That(index.SizeInBytes).IsEqualTo(0);
        await Assert.That(index.Add("b", now)).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Shorter_window_frees_older_ids_at_once()
    {
        var index = new DedupIndex(TimeSpan.FromMinutes(10), new MemoryBudget(long.MaxValue));
        index.Add("old", Start);
        index.Add("recent", Start + TimeSpan.TicksPerMinute);
        var now = Start + TimeSpan.TicksPerMinute + 1;

        index.SetWindow(Window, now);

        await Assert.That(index.NextExpiryTicks!.Value).IsLessThanOrEqualTo(now);
        await Assert.That(index.Add("recent", now)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("old", now)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.NextExpiryTicks).IsEqualTo(Start + TimeSpan.TicksPerMinute + Window.Ticks);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Longer_window_keeps_live_ids_longer_and_brings_none_back(bool removeFirst)
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("expired", Start);
        index.Add("live", Start + 1);
        var now = Start + Window.Ticks;
        if (removeFirst)
        {
            index.RemoveExpired(now, 10);
        }

        index.SetWindow(Window * 2, now);

        await Assert.That(index.Add("expired", now)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("live", Start + (Window.Ticks * 2))).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("live", Start + 1 + (Window.Ticks * 2))).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Lengthening_after_shortening_brings_no_id_back()
    {
        var index = new DedupIndex(TimeSpan.FromMinutes(10), new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        var now = Start + TimeSpan.TicksPerMinute;

        // Nothing is removed in between, so only the time of the change can say that the entry has gone.
        index.SetWindow(Window, now);
        index.SetWindow(TimeSpan.FromMinutes(10), now);

        await Assert.That(index.NextExpiryTicks!.Value).IsLessThanOrEqualTo(now);
        await Assert.That(index.Add("a", now)).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Full_history_refuses_new_ids_until_entries_expire()
    {
        var index = new DedupIndex(Window, CreateBudget(3 * (DedupIndex.EntryOverhead + sizeof(char))));
        index.Add("a", Start);
        index.Add("b", Start + 1);
        index.Add("c", Start + 2);
        var size = index.SizeInBytes;

        var beforeEnd = Start + Window.Ticks - 1;
        await Assert.That(index.Add("d", beforeEnd)).IsEqualTo(DedupResult.NoRoom);
        await Assert.That(index.Add("a", beforeEnd)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.SizeInBytes).IsEqualTo(size);

        var afterEnd = Start + Window.Ticks;
        await Assert.That(index.Add("d", afterEnd)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("e", afterEnd)).IsEqualTo(DedupResult.NoRoom);
        await Assert.That(index.Add("b", afterEnd)).IsEqualTo(DedupResult.Duplicate);
    }

    [Test]
    public async Task Expired_id_is_added_again_when_the_history_is_full()
    {
        var index = new DedupIndex(Window, CreateBudget(2 * (DedupIndex.EntryOverhead + sizeof(char))));
        index.Add("a", Start);
        index.Add("b", Start);

        await Assert.That(index.Add("b", Start + Window.Ticks)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("b", Start + Window.Ticks)).IsEqualTo(DedupResult.Duplicate);
    }

    [Test]
    public async Task One_call_removes_at_most_the_given_number_of_entries()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        AddMany(index, 100, Start);
        index.SetWindow(Window / 2, Start + Window.Ticks);

        await Assert.That(index.Count).IsEqualTo(100);
        await Assert.That(index.RemoveExpired(Start + Window.Ticks, 64)).IsEqualTo(64);
        await Assert.That(index.Count).IsEqualTo(36);
        await Assert.That(index.RemoveExpired(Start + Window.Ticks, 64)).IsEqualTo(36);
        await Assert.That(index.NextExpiryTicks).IsNull();
    }

    [Test]
    public async Task Clock_that_is_set_back_does_not_shorten_a_window()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        index.Add("b", Start - 100);

        // The entries stay in order, so the second one does not end before the first.
        await Assert.That(index.Add("b", Start - 100 + Window.Ticks)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.RemoveExpired(Start + Window.Ticks, 10)).IsEqualTo(2);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Id_added_after_the_clock_is_set_back_behind_a_window_change_is_remembered(bool removeFirst)
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("old", Start);
        var changed = Start + Window.Ticks;
        index.SetWindow(Window, changed);
        if (removeFirst)
        {
            index.RemoveExpired(changed, 10);
        }

        // Every entry up to Start is forgotten, and the new one must not count as one of them.
        var setBack = Start - 100;
        await Assert.That(index.Add("a", setBack)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("a", setBack)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("a", setBack + Window.Ticks - 1)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Add("a", Start + 1 + Window.Ticks)).IsEqualTo(DedupResult.Added);
    }

    [Test]
    public async Task Id_added_again_after_the_clock_is_set_back_is_remembered()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        index.Add("a", Start);
        var position = index.NextPosition;
        index.Add("a", Start + Window.Ticks);
        index.Undo(position);

        // Replacing the expired entry forgot every entry up to Start, and the history is empty again.
        await Assert.That(index.Count).IsEqualTo(0);
        await Assert.That(index.Add("a", Start - 100)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Add("a", Start - 100)).IsEqualTo(DedupResult.Duplicate);
    }

    [Test]
    public async Task Stored_id_does_not_grow_a_full_buffer()
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        var capacity = index.Capacity;
        AddMany(index, capacity, Start);
        var id = 0.ToString("D36", CultureInfo.InvariantCulture);

        await Assert.That(index.Add(id, Start)).IsEqualTo(DedupResult.Duplicate);
        await Assert.That(index.Capacity).IsEqualTo(capacity);
        await Assert.That(index.Add(id, Start + Window.Ticks)).IsEqualTo(DedupResult.Added);
        await Assert.That(index.Capacity).IsEqualTo(capacity);
        await Assert.That(index.Count).IsEqualTo(capacity);
    }

    // Just after doubling, the most space is free. 100,000 is the number that issue #85 asks for.
    [Test]
    [NotInParallel]
    [Arguments(100_000)]
    [Arguments(65_537)]
    public async Task Memory_is_within_the_charge_and_released_after_the_entries_expire(int count)
    {
        var index = new DedupIndex(Window, new MemoryBudget(long.MaxValue));
        var idle = (index.Capacity, index.LookupCapacity);
        long used, charged, left;
        using (Heap.HoldFinalizers())
        {
            var before = Heap.GetLiveBytes();

            AddMany(index, count, Start);
            used = Heap.GetLiveBytes() - before;
            charged = index.SizeInBytes;

            while (index.RemoveExpired(Start + Window.Ticks, 64) > 0)
            {
            }

            left = Heap.GetLiveBytes() - before;
        }

        TestContext.Current!.Output.WriteLine(
            $"{count} ids: {used / (double)count:F1} bytes each, charged {charged / (double)count:F1}, {left} bytes left");

        await Assert.That(used).IsLessThanOrEqualTo(charged);
        await Assert.That(left).IsLessThan(charged / 20);
        await Assert.That(index.SizeInBytes).IsEqualTo(0);
        await Assert.That((index.Capacity, index.LookupCapacity)).IsEqualTo(idle);
        GC.KeepAlive(index);
    }

    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task Random_operations_give_the_same_answers_as_a_simple_list(int seed)
    {
        // The seed makes a failure repeatable.
        var random = new Random(seed);
        const int MaximumEntries = 40;
        const int Charge = DedupIndex.EntryOverhead + (2 * sizeof(char));
        var budget = CreateBudget(MaximumEntries * Charge);
        var index = new DedupIndex(TimeSpan.FromTicks(50), budget);

        // Holds only live entries, and forgets them at the moment they expire.
        var model = new List<(string Id, long Added)>();
        var window = 50L;
        var now = Start;
        var answers = new int[3];

        for (var step = 0; step < 50_000; step++)
        {
            now += random.Next(3);
            model.RemoveAll(entry => entry.Added + window <= now);
            switch (random.Next(20))
            {
                case 0:
                    window = random.Next(1, 120);
                    index.SetWindow(TimeSpan.FromTicks(window), now);
                    model.RemoveAll(entry => entry.Added + window <= now);
                    break;

                case 1:
                    var stored = index.Count;
                    var maximum = random.Next(8);
                    var removed = index.RemoveExpired(now, maximum);
                    await Assert.That(removed).IsEqualTo(Math.Min(maximum, stored - model.Count));
                    break;

                case 2 or 3:
                    // A batch that is refused after its ids were added.
                    var position = index.NextPosition;
                    var copy = model.ToList();
                    for (var i = random.Next(6); i >= 0; i--)
                    {
                        await AddToBoth();
                    }

                    index.Undo(position);
                    model = copy;
                    break;

                default:
                    await AddToBoth();
                    break;
            }

            await Assert.That(index.SizeInBytes).IsEqualTo((long)index.Count * Charge);
            await Assert.That(budget.UsedInBytes).IsEqualTo(index.SizeInBytes);
            await Assert.That(index.Count).IsBetween(model.Count, MaximumEntries);
            if (index.Count == model.Count)
            {
                await Assert.That(index.NextExpiryTicks).IsEqualTo(model.Count == 0 ? null : model[0].Added + window);
            }
            else
            {
                await Assert.That(index.NextExpiryTicks!.Value).IsLessThanOrEqualTo(now);
            }
        }

        // Every answer has to occur, or the sequence proves nothing about it.
        await Assert.That(answers.Min()).IsGreaterThan(100);

        async Task AddToBoth()
        {
            var id = random.Next(100).ToString("D2", CultureInfo.InvariantCulture);
            var expected = model.Exists(entry => entry.Id == id) ? DedupResult.Duplicate
                : model.Count == MaximumEntries ? DedupResult.NoRoom
                : DedupResult.Added;
            if (expected == DedupResult.Added)
            {
                model.Add((id, now));
            }

            answers[(int)expected]++;
            await Assert.That(index.Add(id, now)).IsEqualTo(expected);
        }
    }

    /// <summary>Creates a budget that has room again as soon as an entry is gone, so that the exact limit can be tested.</summary>
    private static MemoryBudget CreateBudget(long limitInBytes) => new(limitInBytes, resumePercentage: 100);

    private static void AddMany(DedupIndex index, int count, long nowTicks)
    {
        for (var i = 0; i < count; i++)
        {
            // As long as a uuid, which is what the SDKs use when the application sets no id.
            index.Add(i.ToString("D36", CultureInfo.InvariantCulture), nowTicks);
        }
    }

    /// <summary>The caller can reserve the memory of an id before, or leave that to the history. Both must end in the same state.</summary>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task Reserved_id_gives_the_same_result_as_one_that_reserves_its_own_memory(int seed)
    {
        var random = new Random(seed);
        var ownMemory = new MemoryBudget(long.MaxValue);
        var reservedMemory = new MemoryBudget(long.MaxValue);
        var own = new DedupIndex(Window, ownMemory);
        var reserved = new DedupIndex(Window, reservedMemory);
        var now = Start;
        for (var step = 0; step < 5_000; step++)
        {
            now += random.Next(3) * TimeSpan.TicksPerSecond;
            var id = $"{new string('x', random.Next(4))}{random.Next(60)}";
            var position = own.NextPosition;
            var expected = own.Add(id, now);

            await Assert.That(reservedMemory.TryReserve(DedupIndex.ChargeOf(id))).IsTrue();
            var result = reserved.Add(id, now, isReserved: true);
            if (result != DedupResult.Added)
            {
                reservedMemory.Release(DedupIndex.ChargeOf(id));
            }

            await Assert.That(result).IsEqualTo(expected);
            if (random.Next(8) == 0)
            {
                own.Undo(position);
                reserved.Undo(position);
            }

            if (random.Next(4) == 0)
            {
                var count = random.Next(5);
                await Assert.That(reserved.RemoveExpired(now, count)).IsEqualTo(own.RemoveExpired(now, count));
            }

            await Assert.That((reserved.Count, reserved.SizeInBytes, reserved.NextExpiryTicks)).IsEqualTo((own.Count, own.SizeInBytes, own.NextExpiryTicks));
            await Assert.That(ownMemory.UsedInBytes).IsEqualTo(own.SizeInBytes);
            await Assert.That(reservedMemory.UsedInBytes).IsEqualTo(reserved.SizeInBytes);
        }
    }
}
